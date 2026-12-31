"""Canonical environment capture includes declared files and rejects escapes."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch
from zipfile import Path as ZipPath
from zipfile import ZipFile

import pytest

from artisan.execution.environments.source import (
    capture_environment_source,
    read_environment_inputs,
)
from artisan.schemas.operation_config.environment import Environment


@pytest.fixture
def source(tmp_path: Path) -> Path:
    (tmp_path / "pixi.toml").write_text(
        '[workspace]\nname="example"\nplatforms=["linux-64"]\n'
        '[activation]\nscripts=["activate.sh"]\n'
        '[tool.dexterity-artisan.environment]\nassets=["data/config.json"]\n'
    )
    (tmp_path / "activate.sh").write_text("export EXAMPLE=literal\n")
    (tmp_path / "activate.sh").chmod(0o755)
    (tmp_path / "data").mkdir()
    (tmp_path / "data/config.json").write_text('{"scale":3}')
    (tmp_path / ".env").write_text("UNRELATED=excluded")
    (tmp_path / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {"default": {"packages": {"linux-64": []}}},
                "packages": [],
            }
        )
    )
    return tmp_path


def test_declaration_requires_explicit_source_and_does_not_read_or_provision() -> None:
    with patch.object(Path, "read_bytes", side_effect=AssertionError("read")):
        declaration = Environment.from_pixi(Path("/synthetic/pixi.toml"), name="tool-a")
    assert declaration.name == "tool-a"
    with pytest.raises(ValueError, match="absolute"):
        Environment.from_pixi("pixi.toml")
    with pytest.raises(ValueError, match="pixi.toml or pyproject.toml"):
        Environment.from_pixi(Path("/synthetic/requirements.txt"))


def test_source_captures_exact_declared_closure_and_preserves_original_bytes(
    source: Path, tmp_path: Path
) -> None:
    declaration = Environment.from_pixi(source / "pixi.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    captured = capture_environment_source(inputs)
    assert [item.path for item in captured.source.files] == [
        "activate.sh",
        "data/config.json",
    ]
    assert dict(captured.raw_files)["pixi.toml"] == (source / "pixi.toml").read_bytes()
    assert dict(captured.raw_files)["pixi.lock"] == (source / "pixi.lock").read_bytes()
    original = (source / "pixi.toml").read_bytes()
    (source / "pixi.toml").write_text("changed")
    destination = tmp_path / "captured"
    captured.write(destination)
    assert (destination / "pixi.toml").read_bytes() == original
    assert not (destination / ".env").exists()
    assert (destination / "activate.sh").stat().st_mode & 0o111 == 0o111


@pytest.mark.parametrize(
    "asset",
    [
        "../outside",
        "/outside",
        "C:/outside",
        "data/*.json",
        "data",
        "data//config.json",
    ],
)
def test_source_rejects_nonfile_or_noncanonical_asset_inputs(
    source: Path, asset: str
) -> None:
    manifest = source / "pixi.toml"
    manifest.write_text(manifest.read_text().replace("data/config.json", asset))
    with pytest.raises(ValueError, match="relative paths|regular file"):
        inputs = read_environment_inputs(
            Environment.from_pixi(manifest), platform="linux-64"
        )
        capture_environment_source(inputs)


def test_source_rejects_symlink_input(source: Path) -> None:
    asset = source / "data/config.json"
    asset.unlink()
    asset.symlink_to(source / ".env")
    inputs = read_environment_inputs(
        Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
    )
    with pytest.raises(ValueError, match="symbolic links"):
        capture_environment_source(inputs)


@pytest.mark.parametrize(
    "config",
    [
        'assets=["activate.sh", "activate.sh"]',
        'asset=["activate.sh"]',
        'assets="activate.sh"',
    ],
)
def test_source_strictly_validates_extension(source: Path, config: str) -> None:
    manifest = source / "pixi.toml"
    manifest.write_text(
        manifest.read_text().replace('assets=["data/config.json"]', config)
    )
    with pytest.raises(ValueError, match="duplicates|only the assets|list of strings"):
        read_environment_inputs(Environment.from_pixi(manifest), platform="linux-64")


def test_source_uses_same_extension_in_pyproject(source: Path) -> None:
    original = source / "pixi.toml"
    manifest = source / "pyproject.toml"
    manifest.write_text(
        original.read_text()
        .replace("[workspace]", "[tool.pixi.workspace]")
        .replace("[activation]", "[tool.pixi.activation]")
    )
    inputs = read_environment_inputs(
        Environment.from_pixi(manifest), platform="linux-64"
    )
    assert "data/config.json" in inputs.paths
    assert "pyproject.toml" not in inputs.paths
    assert dict(inputs.raw_files)["pyproject.toml"] == manifest.read_bytes()


def test_source_captures_feature_target_and_inline_environment_scripts(
    source: Path,
) -> None:
    manifest = source / "pixi.toml"
    manifest.write_text(
        manifest.read_text()
        + """
[target.unix.activation]
scripts=["unix.sh"]
[feature.tool.target.linux.activation]
scripts=["linux.sh"]
[feature.tool.target.win-64.activation]
scripts=["windows.bat"]
[environments.default]
features=["tool"]
activation={scripts=["inline.sh"]}
"""
    )
    for name in ("unix.sh", "linux.sh", "windows.bat", "inline.sh"):
        (source / name).write_text("synthetic activation")
    inputs = read_environment_inputs(
        Environment.from_pixi(manifest), platform="linux-64"
    )
    assert {"unix.sh", "linux.sh", "inline.sh", "activate.sh"} <= set(inputs.paths)
    assert "windows.bat" not in inputs.paths


def test_source_package_resource_snapshot_survives_closed_resource(
    source: Path,
) -> None:
    archive = source / "resources.zip"
    with ZipFile(archive, "w") as stream:
        for name in ("pixi.toml", "pixi.lock", "activate.sh", "data/config.json"):
            stream.write(source / name, f"package/{name}")
    with ZipFile(archive) as stream:
        resource = ZipPath(stream, "package/pixi.toml")
        inputs = read_environment_inputs(
            Environment.from_pixi(resource), platform="linux-64"
        )
        captured = capture_environment_source(inputs)
    captured.write(source / "prepared")
    assert (source / "prepared/data/config.json").read_text() == '{"scale":3}'


def test_source_infers_locked_local_wheel_and_requires_source_package_selection(
    source: Path,
) -> None:
    wheel = source / "example.whl"
    wheel.write_bytes(b"synthetic wheel")
    lock = json.loads((source / "pixi.lock").read_text())
    lock["environments"]["default"]["packages"]["linux-64"] = [
        {"pypi": "./example.whl"},
        {"pypi": "./"},
    ]
    lock["packages"] = [
        {"pypi": "./example.whl", "name": "external"},
        {"pypi": "./", "name": "example", "requires_dist": ["packaging==25"]},
    ]
    (source / "pixi.lock").write_text(json.dumps(lock))
    inputs = read_environment_inputs(
        Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
    )
    assert "example.whl" in inputs.paths
    assert inputs.packages[0].root == "."
    with pytest.raises(ValueError, match="Every locked local package"):
        capture_environment_source(inputs)


@pytest.mark.parametrize("scheme", ["http", "https", "direct+http", "direct+https"])
@pytest.mark.parametrize("selected", [False, True])
def test_source_keeps_remote_wheels_in_the_exact_lock_without_local_capture(
    source: Path, scheme: str, selected: bool
) -> None:
    path = f"{scheme}://example.invalid/example-1.0-py3-none-any.whl#sha256={'a' * 64}"
    lock_path = source / "pixi.lock"
    lock = json.loads(lock_path.read_text())
    lock["environments"]["default"]["packages"]["linux-64"] = (
        [{"pypi": path}] if selected else []
    )
    lock["packages"] = [{"pypi": path, "name": "example", "sha256": "a" * 64}]
    original = json.dumps(lock).encode()
    lock_path.write_bytes(original)
    declaration = Environment.from_pixi(source / "pixi.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    assert inputs.packages == ()
    assert set(inputs.paths) == {
        "activate.sh",
        "data/config.json",
    }
    captured = capture_environment_source(inputs)
    assert dict(captured.raw_files)["pixi.lock"] == original
    assert lock_path.read_bytes() == original
    changed_path = path.replace("a" * 64, "b" * 64)
    if selected:
        lock["environments"]["default"]["packages"]["linux-64"][0]["pypi"] = (
            changed_path
        )
    lock["packages"][0]["pypi"] = changed_path
    lock["packages"][0]["sha256"] = "b" * 64
    lock_path.write_text(json.dumps(lock))
    updated_inputs = read_environment_inputs(declaration, platform="linux-64")
    if selected:
        assert (
            capture_environment_source(updated_inputs).source.digest
            != captured.source.digest
        )
    else:
        assert (
            capture_environment_source(updated_inputs).source.digest
            == captured.source.digest
        )


@pytest.mark.parametrize("scheme", ["git+https", "git+http", "git+ssh"])
@pytest.mark.parametrize("selected", [False, True])
def test_source_captures_locked_git_revision_without_local_files(
    source: Path, scheme: str, selected: bool
) -> None:
    revision = "a" * 40
    path = f"{scheme}://example.invalid/project.git?rev={revision}#{revision}"
    lock_path = source / "pixi.lock"
    lock = json.loads(lock_path.read_text())
    lock["environments"]["default"]["packages"]["linux-64"] = (
        [{"pypi": path}] if selected else []
    )
    lock["packages"] = [{"pypi": path, "name": "example", "version": "1.0"}]
    original = json.dumps(lock).encode()
    lock_path.write_bytes(original)
    inputs = read_environment_inputs(
        Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
    )
    assert inputs.packages == ()
    assert set(inputs.paths) == {
        "activate.sh",
        "data/config.json",
    }
    captured = capture_environment_source(inputs)
    assert dict(captured.raw_files)["pixi.lock"] == original
    assert lock_path.read_bytes() == original
    lock_path.write_bytes(original.replace(revision.encode(), b"b" * 40))
    updated_inputs = read_environment_inputs(
        Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
    )
    if selected:
        assert (
            capture_environment_source(updated_inputs).source.digest
            != captured.source.digest
        )
    else:
        assert (
            capture_environment_source(updated_inputs).source.digest
            == captured.source.digest
        )


@pytest.mark.parametrize(
    "path",
    [
        "direct+file:///outside.whl",
        "direct+ftp://example.invalid/example.whl",
        "direct+https:/example.invalid/example.whl",
        "file:///outside.whl",
        "git+file:///outside/project",
        "git+https:/example.invalid/project.git",
        "git+ftp://example.invalid/project.git",
        "./../outside.whl",
    ],
)
def test_source_rejects_unsupported_lock_urls_and_escaping_local_wheels(
    source: Path, path: str
) -> None:
    lock = json.loads((source / "pixi.lock").read_text())
    lock["environments"]["default"]["packages"]["linux-64"] = [{"pypi": path}]
    lock["packages"] = [{"pypi": path, "name": "example"}]
    (source / "pixi.lock").write_text(json.dumps(lock))
    with pytest.raises(ValueError, match="canonical relative paths"):
        read_environment_inputs(
            Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
        )


def test_source_captures_only_pyproject_of_unselected_local_dependencies(
    source: Path,
) -> None:
    package = source / "other"
    package.mkdir()
    (package / "pyproject.toml").write_text(
        '[project]\nname="other"\nversion="1.0"\n'
        '[build-system]\nrequires=["setuptools"]\nbuild-backend="setuptools.build_meta"\n'
    )
    (package / "private.py").write_text("unselected source")
    lock = json.loads((source / "pixi.lock").read_text())
    lock["packages"] = [{"pypi": "./other", "name": "other"}]
    (source / "pixi.lock").write_text(json.dumps(lock))
    declaration = Environment.from_pixi(source / "pixi.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    assert inputs.packages == ()
    captured = capture_environment_source(inputs)
    assert "other/pyproject.toml" in {item.path for item in captured.source.files}
    assert "other/private.py" not in {item.path for item in captured.source.files}


@pytest.mark.parametrize("variant", ["linux-64-glibc-2-34", "linux-64-cuda-12-6", "p1"])
def test_source_resolves_named_subdir_variant_and_relocates_exact_locked_wheel(
    source: Path,
    variant: str,
) -> None:
    wheel = source / "example-1.0-py3-none-any.whl"
    wheel.write_bytes(b"locked local wheel bytes")
    lock = {
        "version": 7,
        "platforms": [
            {
                "name": variant,
                "subdir": "linux-64",
                "virtual-packages": ["__glibc=2.34"],
            }
        ],
        "environments": {
            "default": {"packages": {variant: [{"pypi": "./" + wheel.name}]}}
        },
        "packages": [{"pypi": "./" + wheel.name, "name": "example", "version": "1.0"}],
    }
    original = json.dumps(lock, indent=2).encode() + b"\n"
    (source / "pixi.lock").write_bytes(original)
    declaration = Environment.from_pixi(source / "pixi.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    assert wheel.name in inputs.paths
    assert inputs.packages == ()
    captured = capture_environment_source(inputs)
    relocated = source / "relocated"
    captured.write(relocated)
    assert (relocated / "pixi.lock").read_bytes() == original
    assert (relocated / wheel.name).read_bytes() == wheel.read_bytes()
    assert (source / "pixi.lock").read_bytes() == original
    assert (
        capture_environment_source(
            read_environment_inputs(
                Environment.from_pixi(relocated / "pixi.toml"), platform="linux-64"
            )
        ).source
        == captured.source
    )


def test_source_variant_selection_uses_only_the_selected_environment(
    source: Path,
) -> None:
    package = source / "selected"
    package.mkdir()
    (package / "pyproject.toml").write_text(
        '[project]\nname="selected"\nversion="1.0"\n'
    )
    lock = {
        "version": 7,
        "platforms": [
            {"name": "cpu", "subdir": "linux-64"},
            {"name": "gpu", "subdir": "linux-64"},
        ],
        "environments": {
            "default": {"packages": {"cpu": [{"pypi": "./selected"}]}},
            "other": {"packages": {"gpu": []}},
        },
        "packages": [{"pypi": "./selected", "name": "selected", "version": "1.0"}],
    }
    (source / "pixi.lock").write_text(json.dumps(lock))
    inputs = read_environment_inputs(
        Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
    )
    assert [package.root for package in inputs.packages] == ["selected"]
    with pytest.raises(ValueError, match="exactly one platform"):
        read_environment_inputs(
            Environment.from_pixi(source / "pixi.toml"), platform="gpu"
        )


@pytest.mark.parametrize("names", [("cpu", "gpu"), ("linux-64", "gpu")])
def test_source_rejects_ambiguous_subdir_even_when_a_bare_name_exists(
    source: Path, names: tuple[str, str]
) -> None:
    lock = {
        "version": 7,
        "platforms": [{"name": name, "subdir": "linux-64"} for name in names],
        "environments": {"default": {"packages": {name: [] for name in names}}},
        "packages": [],
    }
    (source / "pixi.lock").write_text(json.dumps(lock))
    declaration = Environment.from_pixi(source / "pixi.toml")
    with pytest.raises(ValueError, match="exactly one platform"):
        read_environment_inputs(declaration, platform="linux-64")
    with pytest.raises(ValueError, match="exactly one platform"):
        read_environment_inputs(declaration, platform="gpu")


@pytest.mark.parametrize(
    ("platforms", "packages", "message"),
    [
        (
            [{"name": "linux-64"}, {"name": "linux-64"}],
            {"linux-64": []},
            "duplicate names",
        ),
        ([{"name": "linux-64"}], {"unknown": []}, "unknown platform"),
        (
            [{"name": "arm", "subdir": "linux-aarch64"}],
            {"arm": []},
            "exactly one platform",
        ),
        (
            [{"name": "linux-64", "subdir": "osx-arm64"}],
            {"linux-64": []},
            "exactly one platform",
        ),
        ([{"name": "gpu", "subdir": None}], {"gpu": []}, "nonempty"),
        ([{"name": "", "subdir": "linux-64"}], {"": []}, "nonempty"),
        ({"linux-64": {}}, {"linux-64": []}, "list"),
        (["linux-64"], {"linux-64": []}, "table"),
    ],
)
def test_source_rejects_invalid_or_foreign_platform_descriptors(
    source: Path, platforms: object, packages: dict, message: str
) -> None:
    (source / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "platforms": platforms,
                "environments": {"default": {"packages": packages}},
                "packages": [],
            }
        )
    )
    with pytest.raises(ValueError, match=message):
        read_environment_inputs(
            Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
        )


def test_source_plain_descriptor_can_omit_redundant_subdir(source: Path) -> None:
    lock = json.loads((source / "pixi.lock").read_text())
    lock["platforms"] = [{"name": "linux-64", "virtual-packages": ["__linux=4.18"]}]
    (source / "pixi.lock").write_text(json.dumps(lock))
    assert (
        read_environment_inputs(
            Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
        ).packages
        == ()
    )


@pytest.mark.parametrize(
    "environments", [[], {"default": []}, {"default": {"packages": []}}]
)
def test_source_rejects_malformed_locked_environment_tables(
    source: Path, environments: object
) -> None:
    (source / "pixi.lock").write_text(
        json.dumps({"version": 7, "environments": environments, "packages": []})
    )
    with pytest.raises(ValueError, match="table"):
        read_environment_inputs(
            Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
        )


def test_source_separates_selected_wheels_from_unselected_wheel_placeholders(
    source: Path, tmp_path: Path
) -> None:
    import hashlib
    import stat

    wheels = source / "wheels"
    wheels.mkdir()
    selected_wheel = wheels / "selected-1.0-py3-none-any.whl"
    selected_bytes = b"selected wheel payload"
    selected_wheel.write_bytes(selected_bytes)
    unselected_rel = "wheels/unselected-1.0-py3-none-any.whl"
    # Unselected wheel does not even need to exist on disk during capture.
    assert not (source / unselected_rel).exists()

    lock = json.loads((source / "pixi.lock").read_text())
    lock["environments"]["default"]["packages"]["linux-64"] = [
        {"pypi": "./wheels/selected-1.0-py3-none-any.whl"}
    ]
    lock["environments"]["other"] = {
        "packages": {"linux-64": [{"pypi": f"./{unselected_rel}"}]}
    }
    lock["packages"] = [
        {
            "pypi": "./wheels/selected-1.0-py3-none-any.whl",
            "name": "selected",
            "version": "1.0",
        },
        {
            "pypi": f"./{unselected_rel}",
            "name": "unselected",
            "version": "1.0",
        },
    ]
    (source / "pixi.lock").write_text(json.dumps(lock))

    declaration = Environment.from_pixi(source / "pixi.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    assert "wheels/selected-1.0-py3-none-any.whl" in inputs.paths
    assert unselected_rel not in inputs.paths
    assert inputs.placeholders == (unselected_rel,)

    captured = capture_environment_source(inputs)
    files_by_path = {item.path: item for item in captured.source.files}
    assert "wheels/selected-1.0-py3-none-any.whl" in files_by_path
    assert (
        files_by_path["wheels/selected-1.0-py3-none-any.whl"].sha256
        == hashlib.sha256(selected_bytes).hexdigest()
    )
    assert unselected_rel not in files_by_path
    assert captured.source.placeholders == (unselected_rel,)

    relocated = tmp_path / "relocated"
    captured.write(relocated)
    assert (
        relocated / "wheels/selected-1.0-py3-none-any.whl"
    ).read_bytes() == selected_bytes
    placeholder = relocated / unselected_rel
    assert placeholder.is_file()
    assert placeholder.read_bytes() == b""
    assert stat.S_IMODE(placeholder.stat().st_mode) == 0o644

    # Re-capturing from the relocated workspace reproduces an identical EnvironmentSource.
    recaptured = capture_environment_source(
        read_environment_inputs(
            Environment.from_pixi(relocated / "pixi.toml"), platform="linux-64"
        )
    )
    assert recaptured.source == captured.source

    # Creating or mutating the unselected wheel on disk does not change digest.
    unselected_disk = source / unselected_rel
    unselected_disk.write_bytes(b"first unselected wheel bytes")
    digest_after_create = capture_environment_source(
        read_environment_inputs(declaration, platform="linux-64")
    ).source.digest
    unselected_disk.write_bytes(b"mutated unselected wheel bytes")
    digest_after_mutate = capture_environment_source(
        read_environment_inputs(declaration, platform="linux-64")
    ).source.digest
    assert digest_after_create == captured.source.digest
    assert digest_after_mutate == captured.source.digest


def test_source_keeps_asset_listed_unselected_wheel_in_files(source: Path) -> None:
    wheel_rel = "wheels/asset-1.0-py3-none-any.whl"
    wheel = source / wheel_rel
    wheel.parent.mkdir(parents=True)
    wheel.write_bytes(b"explicit asset wheel bytes")
    manifest = source / "pixi.toml"
    manifest.write_text(
        manifest.read_text().replace(
            'assets=["data/config.json"]',
            f'assets=["data/config.json", "{wheel_rel}"]',
        )
    )
    lock = json.loads((source / "pixi.lock").read_text())
    lock["environments"]["other"] = {
        "packages": {"linux-64": [{"pypi": f"./{wheel_rel}"}]}
    }
    lock["packages"] = [{"pypi": f"./{wheel_rel}", "name": "asset", "version": "1.0"}]
    (source / "pixi.lock").write_text(json.dumps(lock))

    inputs = read_environment_inputs(
        Environment.from_pixi(manifest), platform="linux-64"
    )
    assert wheel_rel in inputs.paths
    assert inputs.placeholders == ()
    captured = capture_environment_source(inputs)
    assert wheel_rel in {item.path for item in captured.source.files}
    assert captured.source.placeholders == ()


@pytest.mark.parametrize(
    "bad_path",
    [
        "./../outside.whl",
        "file:///outside.whl",
        "./.whl",
        "./.pixi/other.whl",
        "./.artisan-wheels/other.whl",
        "./.artisan-activation.json/other.whl",
    ],
)
def test_source_rejects_invalid_unselected_wheel_lock_paths(
    source: Path, bad_path: str
) -> None:
    lock = json.loads((source / "pixi.lock").read_text())
    lock["environments"]["other"] = {"packages": {"linux-64": [{"pypi": bad_path}]}}
    lock["packages"] = [{"pypi": bad_path, "name": "bad", "version": "1.0"}]
    (source / "pixi.lock").write_text(json.dumps(lock))
    with pytest.raises(ValueError, match="canonical relative paths|ordinary wheel"):
        read_environment_inputs(
            Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
        )


@pytest.mark.parametrize(
    "bad_placeholders",
    [
        ("",),
        (".",),
        ("/abs.whl",),
        ("C:/win.whl",),
        ("../escape.whl",),
        ("wheels\\bad.whl",),
        ("wheels:bad.whl",),
        ("__pycache__/a.whl",),
        ("wheels/*.whl",),
        ("wheels//a.whl",),
        ("wheels/not_a_wheel.txt",),
        (".whl",),
        ("wheels/.whl",),
        (".pixi/a.whl",),
        (".artisan-wheels/a.whl",),
        (".artisan-native.json",),
        (".artisan-native.pending.json",),
        (".artisan-activation.json",),
        (".artisan-activation.json/a.whl",),
        ("b.whl", "a.whl"),
        ("a.whl", "a.whl"),
    ],
)
def test_environment_source_rejects_invalid_placeholders(
    bad_placeholders: tuple[str, ...],
) -> None:
    from artisan.schemas.execution.prepared_environment import EnvironmentSource

    with pytest.raises(ValueError, match="Placeholder"):
        EnvironmentSource(
            manifest_name="pixi.toml",
            name="default",
            selected_manifest_sha256="1" * 64,
            selected_lock_sha256="0" * 64,
            placeholders=bad_placeholders,
        )


@pytest.mark.parametrize(
    ("extra_files", "placeholders"),
    [
        (("wheels/a.whl",), ("wheels/a.whl",)),
        (("wheels",), ("wheels/b.whl",)),
        (("a.whl/extra.txt",), ("a.whl",)),
        ((), ("a.whl", "a.whl/b.whl")),
    ],
)
def test_environment_source_rejects_file_placeholder_overlap_and_prefix_collisions(
    extra_files: tuple[str, ...], placeholders: tuple[str, ...]
) -> None:
    from artisan.schemas.execution.prepared_environment import (
        EnvironmentFile,
        EnvironmentSource,
    )

    files = tuple(
        EnvironmentFile(path=name, sha256="0" * 64) for name in sorted(extra_files)
    )
    with pytest.raises(ValueError, match="disjoint|overlap"):
        EnvironmentSource(
            manifest_name="pixi.toml",
            name="default",
            selected_manifest_sha256="1" * 64,
            selected_lock_sha256="0" * 64,
            files=files,
            placeholders=placeholders,
        )


def test_placeholders_serialize_uniformly_and_bind_all_digests() -> None:
    import hashlib

    from artisan.execution.local_profile import LocalLauncherIdentity
    from artisan.modal.bindings import (
        ImageEnvironment,
        ImageLayout,
        ImageStartup,
        ModalRuntimePayload,
        PreparedModalImage,
    )
    from artisan.schemas.execution.container_environment import (
        ContainerLauncherIdentity,
        OCIDerivation,
        PreparedOCIEnvironment,
        PreparedSIFEnvironment,
    )
    from artisan.schemas.execution.prepared_environment import (
        EnvironmentSource,
        PreparedNativeEnvironment,
    )
    from artisan.utils.hashing import canonical_json_bytes

    def domain_digest(domain: str, payload: object) -> str:
        return hashlib.sha256(
            domain.encode() + b"\0" + canonical_json_bytes(payload)
        ).hexdigest()

    source = EnvironmentSource(
        manifest_name="pixi.toml",
        name="default",
        selected_manifest_sha256="1" * 64,
        selected_lock_sha256="0" * 64,
    )
    assert source.model_dump()["placeholders"] == ()
    assert source.model_dump(mode="json")["placeholders"] == []
    assert '"placeholders":[]' in source.model_dump_json()

    source_json = {
        "manifest_name": "pixi.toml",
        "name": "default",
        "selected_manifest_sha256": "1" * 64,
        "selected_lock_sha256": "0" * 64,
        "files": [],
        "packages": [],
        "placeholders": [],
    }
    assert EnvironmentSource.model_validate(source_json) == source
    assert source.digest == domain_digest("artisan.environment-source", source_json)

    native = PreparedNativeEnvironment(
        source=source,
        platform="linux-64",
        pixi_version="0.83.0",
        workspace=Path("/opt/artisan/environment"),
        prefix=Path("/opt/artisan/environment/.pixi/envs/default"),
    )
    native_digest_payload = {
        "source": source_json,
        "platform": "linux-64",
        "pixi_version": "0.83.0",
        "wheels": [],
    }
    assert native.digest == domain_digest(
        "artisan.prepared-native", native_digest_payload
    )

    docker_runtime = ContainerLauncherIdentity(kind="docker", version="28.0.0")
    oci = PreparedOCIEnvironment(
        native=native,
        image_id="sha256:" + "3" * 64,
        base_image_id="sha256:" + "4" * 64,
        recipe_sha256="5" * 64,
        build_runtime=docker_runtime,
    )
    oci_payload = {
        "native": {
            **native_digest_payload,
            "compatibility": None,
            "workspace": "/opt/artisan/environment",
            "prefix": "/opt/artisan/environment/.pixi/envs/default",
        },
        "base_image_id": "sha256:" + "4" * 64,
        "recipe_sha256": "5" * 64,
        "build_runtime": docker_runtime.model_dump(mode="json"),
    }
    assert oci.payload_digest == domain_digest("artisan.oci-payload", oci_payload)
    assert oci.digest == domain_digest(
        "artisan.prepared-oci",
        {**oci_payload, "image_id": "sha256:" + "3" * 64},
    )

    apptainer_runtime = ContainerLauncherIdentity(kind="apptainer", version="1.3.0")
    derivation = OCIDerivation(
        source_image_id="sha256:" + "3" * 64,
        source_config_sha256="8" * 64,
        rootfs_sha256="9" * 64,
        flattened_image_id="sha256:" + "a" * 64,
        archive_sha256="b" * 64,
    )
    sif = PreparedSIFEnvironment(
        oci=oci,
        derivation=derivation,
        sif=Path("/opt/artisan/environment.sif"),
        sha256="c" * 64,
        build_runtime=apptainer_runtime,
    )
    sif_payload = {
        "oci": {**oci_payload, "image_id": "sha256:" + "3" * 64},
        "derivation": derivation.model_dump(mode="json"),
        "sha256": "c" * 64,
        "build_runtime": apptainer_runtime.model_dump(mode="json"),
    }
    assert sif.digest == domain_digest("artisan.prepared-sif", sif_payload)

    img_env = ImageEnvironment(source=source, is_worker=True)
    layout = ImageLayout(
        worker_source=source.digest,
        environments=(img_env,),
        worker_entrypoint_sha256="d" * 64,
    )
    modal_target = PreparedNativeEnvironment(
        source=source,
        platform="linux-64",
        pixi_version="0.83.0",
        workspace=img_env.workspace,
        prefix=img_env.prefix,
    )
    startup = ImageStartup(
        layout=layout,
        targets=(modal_target,),
        launcher=LocalLauncherIdentity(
            pixi_version="0.83.0",
            libc=("glibc", "2.35"),
        ),
        runtime=ModalRuntimePayload(sdk_version="1.4.1"),
        activation_sha256=hashlib.sha256(layout.activation_config()).hexdigest(),
    )
    modal_image = PreparedModalImage(
        image_id="im-TestLegacy1234",
        base_image="debian@sha256:" + "f" * 64,
        recipe_sha256="1" * 64,
        startup=startup,
    )
    modal_dump = modal_image.model_dump(mode="json")
    assert modal_image.digest == domain_digest("artisan.modal-image", modal_dump)

    # Non-empty placeholders serialize, round-trip, and change every digest.
    with_placeholders = source.model_copy(
        update={"placeholders": ("wheels/other-1.0-py3-none-any.whl",)}
    )
    dumped = with_placeholders.model_dump(mode="json")
    assert dumped["placeholders"] == ["wheels/other-1.0-py3-none-any.whl"]
    assert (
        EnvironmentSource.model_validate_json(with_placeholders.model_dump_json())
        == with_placeholders
    )
    assert with_placeholders.digest != source.digest
    assert (
        native.model_copy(update={"source": with_placeholders}).digest != native.digest
    )


def test_sliced_manifest_and_lock_ignore_unrelated_sections_and_track_selected(
    tmp_path: Path,
) -> None:
    manifest = tmp_path / "pyproject.toml"
    lock_path = tmp_path / "pixi.lock"
    base_manifest = """
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.12"

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/demo"]

[tool.pixi.workspace]
channels = ["conda-forge"]
platforms = ["linux-64", "osx-arm64"]

[tool.pixi.dependencies]
python = "3.12.*"

[tool.pixi.feature.docs.dependencies]
nodejs = ">=20"

[tool.pixi.environments]
default = []
docs = { features = ["docs"] }

[tool.pixi.tasks]
test = "pytest"

[tool.ruff]
line-length = 88
"""
    base_lock = {
        "version": 7,
        "platforms": [
            {"name": "linux-64", "subdir": "linux-64"},
            {"name": "osx-arm64", "subdir": "osx-arm64"},
        ],
        "environments": {
            "default": {
                "channels": [{"url": "https://conda.anaconda.org/conda-forge/"}],
                "packages": {
                    "linux-64": [{"conda": "https://example.test/python-linux.conda"}],
                    "osx-arm64": [{"conda": "https://example.test/python-osx.conda"}],
                },
            },
            "docs": {
                "channels": [{"url": "https://conda.anaconda.org/conda-forge/"}],
                "packages": {
                    "linux-64": [{"conda": "https://example.test/node-linux.conda"}],
                },
            },
        },
        "packages": [
            {
                "conda": "https://example.test/python-linux.conda",
                "sha256": "1" * 64,
            },
            {
                "conda": "https://example.test/python-osx.conda",
                "sha256": "2" * 64,
            },
            {
                "conda": "https://example.test/node-linux.conda",
                "sha256": "3" * 64,
            },
        ],
    }
    manifest.write_text(base_manifest)
    lock_path.write_text(json.dumps(base_lock))
    decl = Environment.from_pixi(manifest, name="default")
    baseline = capture_environment_source(
        read_environment_inputs(decl, platform="linux-64")
    ).source

    # 1. Editing ruff, tasks, comments, unrelated docs feature, and unrelated osx-arm64/docs lock
    #    must leave selected_manifest_sha256, selected_lock_sha256, and digest IDENTICAL!
    edited_manifest = (
        base_manifest.replace("line-length = 88", "line-length = 100")
        .replace('test = "pytest"', 'test = "pytest -q"')
        .replace('nodejs = ">=20"', 'nodejs = ">=22"')
        + "\n# trailing comment\n[tool.mypy]\nstrict = true\n"
    )
    edited_lock = json.loads(json.dumps(base_lock))
    edited_lock["packages"][1]["sha256"] = "9" * 64  # osx-arm64 changed
    edited_lock["packages"][2]["sha256"] = "8" * 64  # docs env changed
    manifest.write_text(edited_manifest)
    lock_path.write_text(json.dumps(edited_lock))
    after_unrelated = capture_environment_source(
        read_environment_inputs(decl, platform="linux-64")
    ).source
    assert after_unrelated == baseline
    assert after_unrelated.digest == baseline.digest

    # 2. Editing a selected dependency in manifest invalidates selected_manifest_sha256.
    manifest.write_text(
        edited_manifest.replace('python = "3.12.*"', 'python = "3.12.12"')
    )
    after_dep = capture_environment_source(
        read_environment_inputs(decl, platform="linux-64")
    ).source
    assert after_dep.selected_manifest_sha256 != baseline.selected_manifest_sha256
    assert after_dep.selected_lock_sha256 == baseline.selected_lock_sha256
    assert after_dep.digest != baseline.digest

    # 3. Editing a selected package record in lock invalidates selected_lock_sha256.
    manifest.write_text(base_manifest)
    changed_lock = json.loads(json.dumps(base_lock))
    changed_lock["packages"][0]["sha256"] = "f" * 64
    lock_path.write_text(json.dumps(changed_lock))
    after_lock = capture_environment_source(
        read_environment_inputs(decl, platform="linux-64")
    ).source
    assert after_lock.selected_manifest_sha256 == baseline.selected_manifest_sha256
    assert after_lock.selected_lock_sha256 != baseline.selected_lock_sha256
    assert after_lock.digest != baseline.digest


def test_pixi_toml_with_root_pyproject_retains_root_pyproject_in_source_files(
    tmp_path: Path,
) -> None:
    from artisan.execution.environments.local_packages import build_local_packages

    (tmp_path / "pixi.toml").write_text(
        '[workspace]\nname="tool"\nchannels=["conda-forge"]\nplatforms=["linux-64"]\n'
    )
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname="toolpkg"\nversion="0.1.0"\nrequires-python=">=3.12"\n'
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/toolpkg"]\n'
    )
    (tmp_path / "src/toolpkg").mkdir(parents=True)
    (tmp_path / "src/toolpkg/__init__.py").write_text("x = 1\n")
    (tmp_path / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./"}]}}
                },
                "packages": [
                    {"pypi": "./", "name": "toolpkg", "requires_python": ">=3.12"}
                ],
            }
        )
    )
    decl = Environment.from_pixi(tmp_path / "pixi.toml")
    inputs = read_environment_inputs(decl, platform="linux-64")
    built = build_local_packages(inputs, output_dir=tmp_path / "wheels")
    captured = capture_environment_source(inputs, built.sources)
    assert "pyproject.toml" in {item.path for item in captured.source.files}
    dest = tmp_path / "written"
    captured.write(dest)
    assert (dest / "pixi.toml").is_file()
    assert (dest / "pixi.lock").is_file()
    assert (dest / "pyproject.toml").is_file()


@pytest.mark.parametrize("bad_dep", ["../sibling", "/abs/path/pkg"])
def test_escaping_locked_local_dependency_error_suggests_remedies(
    source: Path, bad_dep: str
) -> None:
    lock = json.loads((source / "pixi.lock").read_text())
    lock["environments"]["default"]["packages"]["linux-64"] = [{"pypi": bad_dep}]
    lock["packages"] = [{"pypi": bad_dep, "name": "external-pkg"}]
    (source / "pixi.lock").write_text(json.dumps(lock))
    with pytest.raises(ValueError) as raised:
        read_environment_inputs(
            Environment.from_pixi(source / "pixi.toml"), platform="linux-64"
        )
    message = str(raised.value)
    assert "canonical relative paths" in message
    assert "extra_packages" in message
    assert ".whl" in message
    assert "Git URL" in message


@pytest.mark.parametrize(
    "bad_readme",
    [
        "",
        ".",
        "/abs/README.md",
        "C:/README.md",
        "../README.md",
        "docs/../README.md",
        "docs\\README.md",
        "docs:README.md",
        "__pycache__/README.md",
        "README*.md",
        "README?.md",
        "README[1].md",
        "./README.md",
        "docs//README.md",
        ".pixi/README.md",
        ".artisan-wheels/README.md",
        ".artisan-overlays/README.md",
        ".artisan-native.json",
        ".artisan-dependencies.json",
        ".artisan-native.pending.json",
        ".artisan-activation.json",
    ],
)
def test_local_package_source_rejects_invalid_ignored_readme(
    bad_readme: str,
) -> None:
    from artisan.schemas.execution.prepared_environment import LocalPackageSource

    with pytest.raises(ValueError, match="ignored README"):
        LocalPackageSource(
            root=".",
            name="demo",
            version="0.1.0",
            top_level_modules=("pkg",),
            source_fingerprint="a" * 64,
            ignored_readme=bad_readme,
        )
