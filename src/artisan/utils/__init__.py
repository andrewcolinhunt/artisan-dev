"""Artisan utility modules."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from artisan.utils.env_file import env_or_dotenv
    from artisan.utils.external_tools import format_args, run_command, to_cli_value
    from artisan.utils.filename import strip_extensions
    from artisan.utils.logging import configure_logging
    from artisan.utils.path import find_project_root
    from artisan.utils.tutorial import TutorialEnv, tutorial_setup

__all__ = [
    "TutorialEnv",
    "configure_logging",
    "env_or_dotenv",
    "find_project_root",
    "format_args",
    "run_command",
    "strip_extensions",
    "to_cli_value",
    "tutorial_setup",
]

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "TutorialEnv": ("artisan.utils.tutorial", "TutorialEnv"),
    "configure_logging": ("artisan.utils.logging", "configure_logging"),
    "env_or_dotenv": ("artisan.utils.env_file", "env_or_dotenv"),
    "find_project_root": ("artisan.utils.path", "find_project_root"),
    "format_args": ("artisan.utils.external_tools", "format_args"),
    "run_command": ("artisan.utils.external_tools", "run_command"),
    "strip_extensions": ("artisan.utils.filename", "strip_extensions"),
    "to_cli_value": ("artisan.utils.external_tools", "to_cli_value"),
    "tutorial_setup": ("artisan.utils.tutorial", "tutorial_setup"),
}


def __getattr__(name: str) -> object:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_name, attr_name = target
    from importlib import import_module

    return getattr(import_module(module_name), attr_name)
