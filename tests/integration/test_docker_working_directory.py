"""Exact managed Docker commands override the test image's declared WORKDIR."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest
from fixtures.docker_commands import DockerCommandProbe

from artisan.utils import external_tools
from artisan.utils.external_tools import run_command

pytestmark = pytest.mark.integration


def test_docker_working_directory(docker_image: str, tmp_path: Path) -> None:
    inspected = subprocess.run(
        ["docker", "image", "inspect", docker_image],
        capture_output=True,
        text=True,
        check=True,
    )
    declaration = json.loads(inspected.stdout)[0]
    assert declaration["Config"]["WorkingDir"]
    cwd = tmp_path / "execution with spaces"
    cwd.mkdir()
    assert declaration["Config"]["WorkingDir"] != str(cwd)
    environment = DockerCommandProbe(image=declaration["Id"])
    command = ["sh", "-c", "pwd > relative-result.txt"]
    with patch.object(
        external_tools, "ManagedCommand", wraps=external_tools.ManagedCommand
    ) as launch:
        result = run_command(environment, command, cwd=str(cwd))
    launch.assert_called_once()
    assert launch.call_args.kwargs["docker_create"] == [
        "docker",
        "create",
        "--pull=never",
        "--network=none",
        "--workdir",
        str(cwd),
        "--mount",
        f"type=bind,source={cwd},target={cwd}",
        declaration["Id"],
        *command,
    ]
    assert result.returncode == 0
    assert (cwd / "relative-result.txt").read_text().strip() == str(cwd)
