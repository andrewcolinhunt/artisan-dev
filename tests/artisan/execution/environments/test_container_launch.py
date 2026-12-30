"""Container launch preserves exact software, explicit mounts and literal values."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pytest

from artisan.execution.compute.prepared import EXIT_MARKER_SNIPPET
from artisan.execution.environments.container_launch import (
    PreparedContainerCommandEnvironment,
    container_executable,
    validate_container_bind_path,
)
from artisan.execution.environments.container_runtime import (
    ApptainerRuntime,
    DockerRuntime,
    capture_gpu_driver,
)
from artisan.schemas.execution.container_environment import (
    PreparedOCIEnvironment,
    PreparedSIFEnvironment,
)


@pytest.mark.parametrize(
    ("injections", "expected_user"),
    [
        ({}, "uid-45678"),
        ({"USER": "selected-user"}, "selected-user"),
        ({"USER": "selected-user", "LOGNAME": "selected-logname"}, "selected-logname"),
    ],
)
def test_docker_launch_supplies_user_lookup_for_numeric_uid(
    tmp_path: Path,
    oci: PreparedOCIEnvironment,
    docker: DockerRuntime,
    monkeypatch: pytest.MonkeyPatch,
    injections: dict[str, str],
    expected_user: str,
) -> None:
    monkeypatch.setattr("os.getuid", lambda: 45678)
    monkeypatch.setattr("os.getgid", lambda: 45679)
    monkeypatch.setenv("LOGNAME", "host-only-logname")
    monkeypatch.setenv("USER", "host-only-user")
    sandbox = tmp_path / "invocation"
    execute = sandbox / "execute"
    execute.mkdir(parents=True)
    environment = PreparedContainerCommandEnvironment(oci, docker, sandbox, injections)
    argv = environment.wrap_command(["python"], str(execute))

    assert argv[argv.index("--user") + 1] == "45678:45679"
    activated = argv[argv.index("--environment") + 3 : argv.index("/bin/sh")]
    values = dict(item.split("=", 1) for item in activated)
    assert values["USER"] == injections.get("USER", "uid-45678")
    assert values.get("LOGNAME") == injections.get("LOGNAME")
    observed = subprocess.check_output(
        [sys.executable, "-c", "import getpass; print(getpass.getuser())"],
        env=values,
        text=True,
    )
    assert observed.strip() == expected_user


def test_container_executable_stays_in_trusted_prepared_prefix(
    oci: PreparedOCIEnvironment,
) -> None:
    for name in ("python", "missing-tool"):
        assert container_executable(oci.native, name) == str(
            oci.native.prefix / "bin" / name
        )
    for name in (
        "/usr/bin/python",
        "../../../../usr/bin/python",
        str(oci.native.prefix),
    ):
        with pytest.raises(ValueError, match="inside the prepared"):
            container_executable(oci.native, name)


def test_docker_launch_preserves_literal_values_and_exact_container_owner(
    tmp_path: Path,
    oci: PreparedOCIEnvironment,
    docker: DockerRuntime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sandbox = tmp_path / "session/invocation"
    execute = sandbox / "execute"
    execute.mkdir(parents=True)
    carrier = tmp_path / "carrier.bin"
    carrier.write_bytes(b"input")
    literal = 'literal $value, spaces and "quotes"\nsecond line'
    environment = PreparedContainerCommandEnvironment(
        oci,
        docker,
        sandbox,
        {"PROBE_LITERAL": literal, "PROBE_CREDENTIAL": "synthetic"},
        (carrier,),
    )
    monkeypatch.setenv("PYTHONPATH", "/worker-only")
    monkeypatch.setenv("LD_LIBRARY_PATH", "/worker-only/lib")
    argv, create = environment.prepare_container_argv(
        ["python", "-c", "pass"], str(execute)
    )
    host_env = environment.prepare_env()
    assert "--pull=never" in argv
    assert oci.image_id in argv
    assert f"PROBE_LITERAL={literal}" in argv
    assert "PROBE_CREDENTIAL=synthetic" in argv
    assert environment.exit_marker is not None
    assert not environment.exit_marker.status_path.exists()
    assert environment.exit_marker.status_path.parent == environment.scratch
    assert argv[argv.index("/bin/sh") :] == [
        "/bin/sh",
        "-c",
        EXIT_MARKER_SNIPPET,
        "artisan-exit",
        str(environment.exit_marker.status_path),
        str(oci.native.prefix / "bin/python"),
        "-c",
        "pass",
    ]
    assert "PYTHONPATH" not in host_env
    assert "LD_LIBRARY_PATH" not in host_env
    assert host_env["DOCKER_HOST"] == docker.endpoint
    assert f"type=bind,source={carrier},target={carrier},readonly" in argv
    assert f"type=bind,source={sandbox.parent},target={sandbox.parent},readonly" in argv
    assert f"type=bind,source={execute},target={execute}" in argv
    assert argv[:3] == [str(docker.executable), "run", "--rm"]
    assert create == [
        "docker",
        "create",
        *argv[3:],
    ]
    assert environment.cancellation_scope == "external"


def test_apptainer_launch_has_explicit_extraction_clean_environment_and_no_engine(
    sif: PreparedSIFEnvironment,
    docker: DockerRuntime,
) -> None:
    runtime = ApptainerRuntime(docker.executable)
    # This profile rejects /dev binds even when pytest uses /dev/shm for scratch.
    with TemporaryDirectory(prefix="artisan-sif-launch-", dir="/tmp") as directory:
        sandbox = Path(directory) / "session/invocation"
        execute = sandbox / "execute"
        execute.mkdir(parents=True)
        environment = PreparedContainerCommandEnvironment(sif, runtime, sandbox)
        argv, create = environment.prepare_container_argv(
            ["python", "-c", "pass"], str(execute)
        )
        assert {"--unsquash", "--containall", "--cleanenv", "--no-eval"} <= set(argv)
        assert str(sif.sif) in argv
        assert environment.exit_marker is not None
        assert argv[argv.index("/bin/sh") :] == [
            "/bin/sh",
            "-c",
            EXIT_MARKER_SNIPPET,
            "artisan-exit",
            str(environment.exit_marker.status_path),
            str(sif.oci.native.prefix / "bin/python"),
            "-c",
            "pass",
        ]
        assert create is None
        assert environment.cancellation_scope == "process_group"
        assert str(runtime.executable.parent) not in environment.prepare_env()["PATH"]
    with pytest.raises(ValueError, match="ordinary filesystem"):
        validate_container_bind_path(Path("/dev/shm/scratch"), runtime)


def test_container_rejects_ownership_and_software_injections(
    tmp_path: Path,
    oci: PreparedOCIEnvironment,
    docker: DockerRuntime,
) -> None:
    for key in ("PYTHONPATH", "LD_LIBRARY_PATH", "PATH", "_ARTISAN_LOCAL_SOFTWARE"):
        with pytest.raises(ValueError, match="cannot replace"):
            PreparedContainerCommandEnvironment(
                oci, docker, tmp_path, {key: "untrusted"}
            )


@pytest.mark.parametrize("devices", [None, (), ("0",)])
def test_gpu_allocation_preserves_unset_empty_and_exact_device(
    tmp_path: Path,
    oci: PreparedOCIEnvironment,
    docker: DockerRuntime,
    devices: tuple[str, ...] | None,
) -> None:
    runtime = DockerRuntime(docker.executable, gpu_devices=devices)
    sandbox = tmp_path / "invocation"
    (sandbox / "execute").mkdir(parents=True)
    argv = PreparedContainerCommandEnvironment(oci, runtime, sandbox).wrap_command(
        ["python"], str(sandbox / "execute")
    )
    assert ("--gpus" in argv) == bool(devices)
    if devices is None:
        assert not any(item.startswith("CUDA_VISIBLE_DEVICES=") for item in argv)
    else:
        assert "CUDA_VISIBLE_DEVICES=" + ("0" if devices else "") in argv


def test_container_exit_marker_can_fall_back_when_shell_wrapping_disabled(
    tmp_path: Path, oci: PreparedOCIEnvironment, docker: DockerRuntime
) -> None:
    sandbox = tmp_path / "invocation"
    execute = sandbox / "execute"
    execute.mkdir(parents=True)
    environment = PreparedContainerCommandEnvironment(
        oci, docker, sandbox, use_exit_marker=False
    )
    assert environment.exit_marker is None
    argv = environment.wrap_command(["python", "-c", "pass"], str(execute))
    assert "/bin/sh" not in argv
    assert argv[-3:] == [str(oci.native.prefix / "bin/python"), "-c", "pass"]
    assert environment.classify_exit(0) == "success"
    assert environment.classify_exit(1) == "tool_failure"
    assert environment.classify_exit(128) == "tool_failure"
    assert environment.classify_exit(255) == "tool_failure"
    for infra in (-9, 125, 126, 127, 137, 143, 192):
        assert environment.classify_exit(infra) == "infrastructure_failure"


def test_gpu_driver_identity_excludes_placement_and_measures_actual_profile() -> None:
    observed = "0, GPU-synthetic, NVIDIA A10, 570.195.03\n"
    with (
        patch("subprocess.check_output", return_value=observed),
        patch(
            "artisan.execution.environments.container_runtime.file_digest",
            return_value="a" * 64,
        ),
    ):
        assert capture_gpu_driver(("0",)) == capture_gpu_driver(("GPU-synthetic",))
        for devices in (("1",), ("all",), ("0", "GPU-synthetic")):
            with pytest.raises(ValueError, match="GPU allocation"):
                capture_gpu_driver(devices)
    with (
        patch(
            "subprocess.check_output",
            return_value=observed.replace("570.195.03", "0.0"),
        ),
        patch(
            "artisan.execution.environments.container_runtime.file_digest",
            return_value="b" * 64,
        ),
    ):
        measured = capture_gpu_driver(("0",))
        assert measured is not None
        assert measured.driver_version == "0.0"
        assert measured.libcuda_sha256 == "b" * 64
