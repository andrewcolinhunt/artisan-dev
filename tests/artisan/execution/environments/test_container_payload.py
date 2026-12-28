"""Provider image layouts retain one canonical source and final-path installs."""

from __future__ import annotations

import hashlib
import json
import tarfile
from pathlib import Path

import pytest

from artisan.execution.environments.container_source import (
    NATIVE_PENDING_FILENAME,
    ContainerBuildInputs,
    write_container_payload,
    write_container_recipe,
    write_worker_code_payload,
    write_worker_deps_payload,
)
from artisan.execution.environments.source import CapturedEnvironment
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    EnvironmentFile,
    EnvironmentSource,
)


def _inputs(context: Path) -> ContainerBuildInputs:
    raw = (("pixi.lock", b"locked packages"), ("pixi.toml", b"canonical declaration"))
    source = EnvironmentSource(
        manifest_name="pixi.toml",
        name="selected",
        selected_manifest_sha256=hashlib.sha256(b"canonical declaration").hexdigest(),
        selected_lock_sha256=hashlib.sha256(b"locked packages").hexdigest(),
    )
    captured = CapturedEnvironment(source, (), raw)
    captured.write(context / "workspace")
    return ContainerBuildInputs(captured, (), (), None, "a" * 64)


@pytest.mark.parametrize(
    "location", ["/opt/artisan/worker", "/opt/artisan/tools/first"]
)
def test_payload_installs_at_each_distinct_final_path_without_rewriting_source(
    tmp_path: Path, location: str
) -> None:
    inputs = _inputs(tmp_path)
    commands = write_container_payload(inputs, tmp_path, workspace=Path(location))
    command, publish = commands
    assert command[1:4] == ("install", "--no-config", "--locked")
    assert command[command.index("--manifest-path") + 1] == location + "/pixi.toml"
    assert command[command.index("--environment") + 1] == "selected"
    with tarfile.open(tmp_path / "payload.tar.xz") as archive:
        members = {item.name: item for item in archive.getmembers() if item.isfile()}
        assert set(members) == {
            location.lstrip("/") + "/" + name for name, _ in inputs.captured.raw_files
        } | {location.lstrip("/") + "/" + NATIVE_PENDING_FILENAME}
        stream = archive.extractfile(
            location.lstrip("/") + "/" + NATIVE_PENDING_FILENAME
        )
        assert stream is not None
        completion = json.loads(stream.read())
        assert "schema_version" not in completion
        assert "files" not in completion
        assert completion["prefix"] == location + "/.pixi/envs/selected"
        assert publish == (
            "/bin/mv",
            location + "/" + NATIVE_PENDING_FILENAME,
            location + "/" + NATIVE_BINDING_FILENAME,
        )
        for name, data in inputs.captured.raw_files:
            stream = archive.extractfile(members[location.lstrip("/") + "/" + name])
            assert stream is not None
            assert stream.read() == data
            assert (tmp_path / "workspace" / name).read_bytes() == data


@pytest.mark.parametrize(
    "workspace",
    [
        Path("relative"),
        Path("/opt/../other"),
        Path("/opt/artisan/builder/child"),
        Path("/opt/artisan"),
    ],
)
def test_payload_rejects_ambiguous_or_overlapping_install_locations(
    tmp_path: Path, workspace: Path
) -> None:
    with pytest.raises(ValueError, match="canonical paths|disjoint"):
        write_container_payload(_inputs(tmp_path), tmp_path, workspace=workspace)
    assert not (tmp_path / "payload.tar.xz").exists()


def test_oci_recipe_keeps_existing_final_prefix_and_locked_command(
    tmp_path: Path,
) -> None:
    inputs = _inputs(tmp_path)
    digest = write_container_recipe(
        inputs, tmp_path, base_image="example@sha256:" + "b" * 64
    )
    recipe = (tmp_path / "Dockerfile").read_bytes()
    assert hashlib.sha256(recipe).hexdigest() == digest
    commands = [
        json.loads(line.removeprefix("RUN "))
        for line in recipe.decode().splitlines()
        if line.startswith("RUN ")
    ]
    assert commands == [
        [
            "/usr/local/bin/artisan-pixi",
            "install",
            "--no-config",
            "--locked",
            "--manifest-path",
            "/opt/artisan/environment/pixi.toml",
            "--environment",
            "selected",
        ],
        [
            "/bin/mv",
            "/opt/artisan/environment/" + NATIVE_PENDING_FILENAME,
            "/opt/artisan/environment/" + NATIVE_BINDING_FILENAME,
        ],
    ]


def test_payload_uses_nondefault_builder_and_worker_paths_without_copying_prefixes(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    from artisan.schemas.execution.prepared_environment import (
        DerivedWheel,
        LocalPackageSource,
        PreparedNativeEnvironment,
        SourcePayload,
    )

    inputs = _inputs(tmp_path)
    builder_root = tmp_path / "builder-source"
    builder_root.mkdir()
    for name, data in inputs.captured.raw_files:
        (builder_root / name).write_bytes(data)
    prefix = builder_root / ".pixi/envs/default"
    prefix.mkdir(parents=True)
    (prefix / "installed-only.txt").write_text("must not be copied")
    builder = PreparedNativeEnvironment.model_validate(
        {
            "source": inputs.captured.source.model_copy(update={"name": "default"}),
            "platform": "linux-64",
            "workspace": builder_root,
            "prefix": prefix,
        }
    )
    wheel = DerivedWheel(
        name="fixture",
        version="1",
        source_root=".",
        source_digest="b" * 64,
        builder_digest="c" * 64,
        filename="fixture-1-py3-none-any.whl",
        sha256="d" * 64,
    )
    (tmp_path / "workspace" / "fixture.py").write_bytes(b"fixture = 1\n")
    package = LocalPackageSource(
        root=".",
        name="fixture",
        version="1",
        files=("fixture.py",),
        payloads=(SourcePayload(path="fixture.py", source="fixture.py"),),
        scan_roots=("fixture.py",),
        membership_sha256="e" * 64,
    )
    captured = CapturedEnvironment(
        inputs.captured.source.model_copy(
            update={
                "files": (
                    EnvironmentFile(
                        path="fixture.py",
                        sha256=hashlib.sha256(b"fixture = 1\n").hexdigest(),
                    ),
                ),
                "packages": (package,),
            }
        ),
        (b"fixture = 1\n",),
        inputs.captured.raw_files,
    )
    commands = write_container_payload(
        replace(inputs, builder=builder, wheels=(wheel,), captured=captured),
        tmp_path,
        workspace=Path("/opt/custom/worker"),
        builder_workspace=Path("/opt/custom/builder"),
    )
    assert commands[0][-2:] == ("--skip", "fixture")
    assert commands[1][-1] == "/opt/custom/builder/pixi.toml"
    assert commands[2][2] == "/opt/custom/builder/.pixi/envs/default/bin/python"
    assert commands[2][commands[2].index("--python") + 1] == (
        "/opt/custom/worker/.pixi/envs/selected/bin/python"
    )
    with tarfile.open(tmp_path / "payload.tar.xz") as archive:
        names = {item.name for item in archive.getmembers() if item.isfile()}
        assert names == {
            f"opt/custom/{kind}/{name}"
            for kind in ("worker", "builder")
            for name, _ in inputs.captured.raw_files
        } | {
            "opt/custom/worker/fixture.py",
            "opt/custom/worker/" + NATIVE_PENDING_FILENAME,
        }
        for name, data in inputs.captured.raw_files:
            stream = archive.extractfile(f"opt/custom/builder/{name}")
            assert stream is not None
            assert stream.read() == data


@pytest.mark.parametrize(
    "builder",
    [
        Path("relative"),
        Path("/opt/../builder"),
        Path("/opt/worker/child"),
        Path("/opt"),
    ],
)
def test_payload_rejects_noncanonical_or_overlapping_builder_path(
    tmp_path: Path, builder: Path
) -> None:
    with pytest.raises(ValueError, match="canonical paths|disjoint"):
        write_container_payload(
            _inputs(tmp_path),
            tmp_path,
            workspace=Path("/opt/worker"),
            builder_workspace=builder,
        )
    assert not (tmp_path / "payload.tar.xz").exists()


def test_payload_archives_unselected_wheel_placeholders_as_zero_byte_files(
    tmp_path: Path,
) -> None:
    raw = (("pixi.lock", b"locked packages"), ("pixi.toml", b"canonical declaration"))
    placeholder_rel = "wheels/unselected-1.0-py3-none-any.whl"
    source = EnvironmentSource(
        manifest_name="pixi.toml",
        name="selected",
        selected_manifest_sha256=hashlib.sha256(b"canonical declaration").hexdigest(),
        selected_lock_sha256=hashlib.sha256(b"locked packages").hexdigest(),
        placeholders=(placeholder_rel,),
    )
    captured = CapturedEnvironment(source, (), raw)
    captured.write(tmp_path / "workspace")
    inputs = ContainerBuildInputs(captured, (), (), None, "a" * 64)
    location = "/opt/artisan/environment"
    write_container_payload(inputs, tmp_path, workspace=Path(location))

    with tarfile.open(tmp_path / "payload.tar.xz") as archive:
        members = {item.name: item for item in archive.getmembers() if item.isfile()}
        placeholder_member = members[location.lstrip("/") + "/" + placeholder_rel]
        assert placeholder_member.size == 0
        assert placeholder_member.mode & 0o777 == 0o644
        stream = archive.extractfile(placeholder_member)
        assert stream is not None
        assert stream.read() == b""
        pending_stream = archive.extractfile(
            location.lstrip("/") + "/" + NATIVE_PENDING_FILENAME
        )
        assert pending_stream is not None
        completion = json.loads(pending_stream.read())
        assert completion["source"]["placeholders"] == [placeholder_rel]


def test_container_and_worker_tar_archives_are_byte_deterministic(
    tmp_path: Path,
) -> None:
    import os

    first_dir = tmp_path / "run-a"
    second_dir = tmp_path / "run-b"
    first_dir.mkdir()
    second_dir.mkdir()
    first_inputs = _inputs(first_dir)
    second_inputs = _inputs(second_dir)
    # Give distinct mtimes to workspace files before archiving.
    for path in (first_dir / "workspace").rglob("*"):
        if path.is_file():
            os.utime(path, (1_700_000_000, 1_700_000_000))
    for path in (second_dir / "workspace").rglob("*"):
        if path.is_file():
            os.utime(path, (1_800_000_000, 1_800_000_000))

    write_container_payload(
        first_inputs, first_dir, workspace=Path("/opt/artisan/worker")
    )
    write_container_payload(
        second_inputs, second_dir, workspace=Path("/opt/artisan/worker")
    )
    assert (first_dir / "payload.tar.xz").read_bytes() == (
        second_dir / "payload.tar.xz"
    ).read_bytes()
    with tarfile.open(first_dir / "payload.tar.xz") as archive:
        for member in archive.getmembers():
            assert (
                member.mtime,
                member.uid,
                member.gid,
                member.uname,
                member.gname,
            ) == (
                0,
                0,
                0,
                "",
                "",
            )

    write_worker_deps_payload(
        first_inputs, first_dir, workspace=Path("/opt/artisan/worker")
    )
    write_worker_deps_payload(
        second_inputs, second_dir, workspace=Path("/opt/artisan/worker")
    )
    assert (first_dir / "worker-deps.tar.xz").read_bytes() == (
        second_dir / "worker-deps.tar.xz"
    ).read_bytes()


def test_worker_deps_excludes_local_code_and_keeps_deps_identical_across_code_edits(
    tmp_path: Path,
) -> None:
    from artisan.schemas.execution.prepared_environment import (
        DerivedWheel,
        LocalPackageSource,
        SourcePayload,
    )

    def _build_worker_context(
        ctx: Path, py_body: bytes, wheel_body: bytes
    ) -> ContainerBuildInputs:
        ctx.mkdir()
        raw = (
            ("pixi.lock", b"locked packages"),
            ("pyproject.toml", b"[project]\nname='pkg'\n"),
        )
        contents = {
            "src/pkg/__init__.py": py_body,
            "sub/pyproject.toml": b"[project]\nname='sub'\n",
            "sub/mod.py": py_body,
        }
        packages = (
            LocalPackageSource(
                root=".",
                name="pkg",
                version="1.0",
                files=("src/pkg/__init__.py",),
                payloads=(
                    SourcePayload(path="pkg/__init__.py", source="src/pkg/__init__.py"),
                ),
                scan_roots=("src/pkg",),
                membership_sha256="a" * 64,
            ),
            LocalPackageSource(
                root="sub",
                name="sub",
                version="1.0",
                files=("mod.py", "pyproject.toml"),
                payloads=(SourcePayload(path="sub/mod.py", source="mod.py"),),
                scan_roots=("mod.py",),
                membership_sha256="b" * 64,
            ),
        )
        source = EnvironmentSource(
            manifest_name="pyproject.toml",
            name="default",
            selected_manifest_sha256="1" * 64,
            selected_lock_sha256="2" * 64,
            files=tuple(
                EnvironmentFile(path=name, sha256=hashlib.sha256(data).hexdigest())
                for name, data in sorted(contents.items())
            ),
            packages=packages,
        )
        captured = CapturedEnvironment(
            source, tuple(contents[record.path] for record in source.files), raw
        )
        captured.write(ctx / "workspace")
        wheel_dir = ctx / "workspace" / ".artisan-wheels"
        wheel_dir.mkdir()
        pkg_wheel_path = wheel_dir / "pkg-1.0-py3-none-any.whl"
        pkg_wheel_path.write_bytes(wheel_body)
        sub_wheel_path = wheel_dir / "sub-1.0-py3-none-any.whl"
        sub_wheel_path.write_bytes(wheel_body)
        wheels = (
            DerivedWheel(
                name="pkg",
                version="1.0",
                source_root=".",
                source_digest=hashlib.sha256(py_body).hexdigest(),
                builder_digest="c" * 64,
                filename=pkg_wheel_path.name,
                sha256=hashlib.sha256(wheel_body).hexdigest(),
            ),
            DerivedWheel(
                name="sub",
                version="1.0",
                source_root="sub",
                source_digest=hashlib.sha256(py_body).hexdigest(),
                builder_digest="c" * 64,
                filename=sub_wheel_path.name,
                sha256=hashlib.sha256(wheel_body).hexdigest(),
            ),
        )
        return ContainerBuildInputs(
            captured,
            wheels,
            (pkg_wheel_path, sub_wheel_path),
            None,
            "d" * 64,
            base_paths=("pixi.lock", "pyproject.toml", "sub/pyproject.toml"),
        )

    ctx1 = tmp_path / "v1"
    ctx2 = tmp_path / "v2"
    in1 = _build_worker_context(ctx1, b"x = 1\n", b"wheel-v1")
    in2 = _build_worker_context(ctx2, b"x = 2\n", b"wheel-v2")

    deps_cmds_1 = write_worker_deps_payload(
        in1, ctx1, workspace=Path("/opt/artisan/worker")
    )
    deps_cmds_2 = write_worker_deps_payload(
        in2, ctx2, workspace=Path("/opt/artisan/worker")
    )
    assert deps_cmds_1 == deps_cmds_2
    assert "--skip" in deps_cmds_1[0]
    assert (ctx1 / "worker-deps.tar.xz").read_bytes() == (
        ctx2 / "worker-deps.tar.xz"
    ).read_bytes()
    with tarfile.open(ctx1 / "worker-deps.tar.xz") as archive:
        member_names = {item.name for item in archive.getmembers() if item.isfile()}
        assert member_names == {
            "opt/artisan/worker/pixi.lock",
            "opt/artisan/worker/pyproject.toml",
            "opt/artisan/worker/sub/pyproject.toml",
        }

    code_cmds_1 = write_worker_code_payload(
        in1, ctx1, workspace=Path("/opt/artisan/worker")
    )
    code_cmds_2 = write_worker_code_payload(
        in2, ctx2, workspace=Path("/opt/artisan/worker")
    )
    assert "--force-reinstall" in code_cmds_1[0]
    assert code_cmds_1 == code_cmds_2
    assert (ctx1 / "worker-code.tar.xz").read_bytes() != (
        ctx2 / "worker-code.tar.xz"
    ).read_bytes()

    # Empty wheels takes the fast path without creating worker-code.tar.xz.
    ctx_fast = tmp_path / "fast"
    ctx_fast.mkdir()
    fast_inputs = _inputs(ctx_fast)
    assert (
        write_worker_code_payload(
            fast_inputs, ctx_fast, workspace=Path("/opt/artisan/worker")
        )
        == ()
    )
    assert not (ctx_fast / "worker-code.tar.xz").exists()
    assert (ctx_fast / NATIVE_BINDING_FILENAME).is_file()


def test_payload_archives_readme_placeholder_as_zero_byte_and_worker_deps_omits_it(
    tmp_path: Path,
) -> None:
    from artisan.schemas.execution.prepared_environment import (
        DerivedWheel,
        LocalPackageSource,
        SourcePayload,
    )

    raw = (
        ("pixi.lock", b"locked packages"),
        ("pyproject.toml", b"[project]\nname='demo'\nreadme='docs/README.md'\n"),
    )
    code_bytes = b"VALUE = 1\n"
    package = LocalPackageSource(
        root=".",
        name="demo",
        version="1.0",
        files=("src/demo/__init__.py",),
        payloads=(
            SourcePayload(path="demo/__init__.py", source="src/demo/__init__.py"),
        ),
        scan_roots=("src/demo",),
        membership_sha256="a" * 64,
        readme_placeholder="docs/README.md",
    )
    source = EnvironmentSource(
        manifest_name="pyproject.toml",
        name="default",
        selected_manifest_sha256="1" * 64,
        selected_lock_sha256="2" * 64,
        files=(
            EnvironmentFile(
                path="src/demo/__init__.py",
                sha256=hashlib.sha256(code_bytes).hexdigest(),
            ),
        ),
        packages=(package,),
    )
    captured = CapturedEnvironment(source, (code_bytes,), raw)
    captured.write(tmp_path / "workspace")
    wheel_dir = tmp_path / "workspace" / ".artisan-wheels"
    wheel_dir.mkdir()
    wheel_path = wheel_dir / "demo-1.0-py3-none-any.whl"
    wheel_path.write_bytes(b"deterministic wheel bytes")
    wheel = DerivedWheel(
        name="demo",
        version="1.0",
        source_root=".",
        source_digest="b" * 64,
        builder_digest="c" * 64,
        filename=wheel_path.name,
        sha256=hashlib.sha256(wheel_path.read_bytes()).hexdigest(),
    )
    inputs = ContainerBuildInputs(
        captured,
        (wheel,),
        (wheel_path,),
        None,
        "d" * 64,
        base_paths=("pixi.lock", "pyproject.toml"),
    )
    location = "/opt/artisan/environment"
    write_container_payload(inputs, tmp_path, workspace=Path(location))
    with tarfile.open(tmp_path / "payload.tar.xz") as archive:
        members = {item.name: item for item in archive.getmembers() if item.isfile()}
        readme_member = members[location.lstrip("/") + "/docs/README.md"]
        assert readme_member.size == 0
        assert readme_member.mode & 0o777 == 0o644
        stream = archive.extractfile(readme_member)
        assert stream is not None
        assert stream.read() == b""
        pending_stream = archive.extractfile(
            location.lstrip("/") + "/" + NATIVE_PENDING_FILENAME
        )
        assert pending_stream is not None
        completion = json.loads(pending_stream.read())
        assert completion["source"]["placeholders"] == []
        assert (
            completion["source"]["packages"][0]["readme_placeholder"]
            == "docs/README.md"
        )

    write_worker_deps_payload(inputs, tmp_path, workspace=Path("/opt/artisan/worker"))
    with tarfile.open(tmp_path / "worker-deps.tar.xz") as archive:
        deps_members = {item.name for item in archive.getmembers() if item.isfile()}
        assert deps_members == {
            "opt/artisan/worker/pixi.lock",
            "opt/artisan/worker/pyproject.toml",
        }

    write_worker_code_payload(inputs, tmp_path, workspace=Path("/opt/artisan/worker"))
    with tarfile.open(tmp_path / "worker-code.tar.xz") as archive:
        code_members = {
            item.name: item for item in archive.getmembers() if item.isfile()
        }
        assert set(code_members) == {
            "opt/artisan/worker/.artisan-wheels/demo-1.0-py3-none-any.whl",
            "opt/artisan/worker/" + NATIVE_PENDING_FILENAME,
        }
        wheel_stream = archive.extractfile(
            code_members["opt/artisan/worker/.artisan-wheels/demo-1.0-py3-none-any.whl"]
        )
        assert wheel_stream is not None
        assert wheel_stream.read() == b"deterministic wheel bytes"
        code_pending = archive.extractfile(
            code_members["opt/artisan/worker/" + NATIVE_PENDING_FILENAME]
        )
        assert code_pending is not None
        code_completion = json.loads(code_pending.read())
        assert code_completion["source"]["placeholders"] == []
        assert (
            code_completion["source"]["packages"][0]["readme_placeholder"]
            == "docs/README.md"
        )
