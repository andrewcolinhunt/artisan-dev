"""Activate a captured Pixi worker before the SDK or application imports.

The worker executes this file directly with isolated stdlib Python.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

PIXI = Path("/usr/local/bin/artisan-pixi")
ENTRYPOINT = Path("/opt/artisan/image-inputs/worker-entrypoint.py")
CONFIG = Path("/opt/artisan/image-inputs/worker-activation.json")
MAX_ACTIVATION_BYTES = 8 * 1024 * 1024
PRESERVED_PREFIXES = ("MODAL_", "CUDA_", "NVIDIA_")
CONTROL_NAMES = frozenset(
    {
        "_ARTISAN_COMMAND_SOCKET",
        "_ARTISAN_COMMAND_SECRET",
        "_ARTISAN_COMMAND_SCOPE",
        "_ARTISAN_PARENT_COMMAND",
        "CUDA_VISIBLE_DEVICES",
        "CUDA_DEVICE_ORDER",
        "NVIDIA_VISIBLE_DEVICES",
        "NVIDIA_DRIVER_CAPABILITIES",
    }
)
STRIPPED_CALLBACK_NAMES = frozenset(
    {
        "ARTISAN_CALLBACK_SOCKET",
        "ARTISAN_CALLBACK_TOKEN",
        "ARTISAN_CALLBACK_DIR",
    }
)


def _configuration(encoded: bytes) -> dict[str, Any]:
    config = json.loads(encoded)
    expected = {
        "workspace",
        "environment",
        "manifest_name",
    }
    if not isinstance(config, dict) or set(config) != expected:
        msg = "Invalid worker activation configuration"
        raise ValueError(msg)
    workspace = Path(config["workspace"])
    if not workspace.is_absolute() or ".." in workspace.parts:
        msg = "Worker activation requires an absolute workspace"
        raise ValueError(msg)
    if (
        config["manifest_name"] not in {"pixi.toml", "pyproject.toml"}
        or not isinstance(config["environment"], str)
        or not config["environment"]
        or any(
            character
            not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
            for character in config["environment"]
        )
    ):
        msg = "Invalid canonical worker selection"
        raise ValueError(msg)
    manifest = workspace / config["manifest_name"]
    if manifest.is_symlink() or not manifest.is_file():
        msg = "Prepared worker activation manifest is unavailable"
        raise ValueError(msg)
    if not PIXI.is_file():
        msg = "Prepared worker activation launcher is unavailable"
        raise ValueError(msg)
    return config


def _shell_hook_command(config: Mapping[str, Any]) -> list[str]:
    return [
        str(PIXI),
        "shell-hook",
        "--json",
        "--as-is",
        "--offline",
        "--no-config",
        "-m",
        str(Path(config["workspace"]) / config["manifest_name"]),
        "-e",
        config["environment"],
    ]


def _shell_hook_bytes(config: Mapping[str, Any], original: Mapping[str, str]) -> bytes:
    result = subprocess.run(
        _shell_hook_command(config),
        env=dict(original),
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=False,
        timeout=30,
    )
    if result.returncode:
        message = "Canonical worker activation failed"
        raise RuntimeError(message)
    if len(result.stdout) > MAX_ACTIVATION_BYTES:
        message = "Worker activation environment exceeds its startup bound"
        raise ValueError(message)
    return result.stdout


def _environment(
    config: Mapping[str, Any], original: Mapping[str, str]
) -> dict[str, str]:
    try:
        payload = json.loads(_shell_hook_bytes(config, original))
    except (UnicodeDecodeError, json.JSONDecodeError):
        message = "Invalid Pixi activation response"
        raise ValueError(message) from None
    if not isinstance(payload, dict):
        message = "Invalid Pixi activation response"
        raise ValueError(message)
    hook_vars = payload.get("environment_variables")
    if not isinstance(hook_vars, dict):
        message = "Invalid Pixi activation response"
        raise ValueError(message)
    environment = dict(original)
    for key, value in hook_vars.items():
        if (
            not isinstance(key, str)
            or not key
            or "=" in key
            or "\0" in key
            or not isinstance(value, str)
            or "\0" in value
        ):
            msg = "Invalid Pixi activation environment"
            raise ValueError(msg)
        environment[key] = value
    for key in set(original) | set(environment):
        if key in original and (
            key.startswith(PRESERVED_PREFIXES) or key in CONTROL_NAMES
        ):
            environment[key] = original[key]
        elif key not in original and (key.startswith("MODAL_") or key in CONTROL_NAMES):
            environment.pop(key, None)
    for key in STRIPPED_CALLBACK_NAMES:
        environment.pop(key, None)
    return environment


def main(arguments: list[str]) -> None:
    """Apply Pixi activation and exec the unchanged SDK Python argv."""
    if not arguments or arguments[0] != str(CONFIG) or len(arguments) < 2:
        msg = "Worker startup requires its fixed configuration and SDK argv"
        raise ValueError(msg)
    config = _configuration(CONFIG.read_bytes())
    environment = _environment(config, os.environ)
    command = arguments[1:]
    executable = shutil.which(command[0], path=environment.get("PATH", os.defpath))
    interpreter = (
        Path(config["workspace"]) / ".pixi/envs" / config["environment"] / "bin/python"
    )
    if executable is None or Path(executable).resolve() != interpreter.resolve():
        msg = "SDK command must use the captured worker interpreter"
        raise ValueError(msg)
    os.execve(executable, command, environment)


if __name__ == "__main__":
    main(sys.argv[1:])
