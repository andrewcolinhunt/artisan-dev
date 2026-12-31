"""Container runtime identity binds version and engine metadata without host hashes."""

from __future__ import annotations

from pathlib import Path

import pytest

from artisan.execution.environments import container_runtime


@pytest.mark.parametrize("devices", [None, (), ("GPU-synthetic",)])
def test_apptainer_identity_excludes_gpu_uuids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, devices: tuple[str, ...] | None
) -> None:
    executable = tmp_path / "apptainer"
    executable.write_bytes(b"launcher")
    executable.chmod(0o755)
    monkeypatch.setattr(
        container_runtime.subprocess,
        "check_output",
        lambda *_args, **_kwargs: "apptainer version 1.5.4",
    )
    runtime = container_runtime.ApptainerRuntime(executable, gpu_devices=devices)
    identity = runtime.identity()
    assert identity.kind == "apptainer"
    assert identity.version == "apptainer version 1.5.4"
    assert "GPU-synthetic" not in identity.model_dump_json()


def test_apptainer_identity_accepts_non_pinned_version_and_rejects_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    executable = tmp_path / "apptainer"
    executable.write_bytes(b"launcher")
    executable.chmod(0o755)
    monkeypatch.setattr(
        container_runtime.subprocess,
        "check_output",
        lambda *_args, **_kwargs: "apptainer version 1.6.0",
    )
    runtime = container_runtime.ApptainerRuntime(executable)
    identity = runtime.identity()
    assert identity.version == "apptainer version 1.6.0"

    monkeypatch.setattr(
        container_runtime.subprocess,
        "check_output",
        lambda *_args, **_kwargs: "   ",
    )
    with pytest.raises(ValueError, match="did not report a version"):
        runtime.identity()


def test_docker_identity_accepts_non_pinned_version_and_rejects_malformed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    executable = tmp_path / "docker"
    executable.write_bytes(b"launcher")
    executable.chmod(0o755)
    runtime = container_runtime.DockerRuntime(executable)

    def fake_output(_self: container_runtime.DockerRuntime, args: list[str]) -> str:
        if args[0] == "version":
            return "29.1.0/29.0.4\n"
        return "engine-123\n"

    monkeypatch.setattr(container_runtime.DockerRuntime, "output", fake_output)
    identity = runtime.identity()
    assert identity.kind == "docker"
    assert identity.version == "29.1.0/29.0.4"
    assert identity.engine_id == "engine-123"

    for bad_version in ("", "/", "29.1.0/", "/29.0.4", "29.1.0"):
        monkeypatch.setattr(
            container_runtime.DockerRuntime,
            "output",
            lambda _self, _args, v=bad_version: v,
        )
        with pytest.raises(ValueError, match="client and server versions"):
            runtime.identity()
