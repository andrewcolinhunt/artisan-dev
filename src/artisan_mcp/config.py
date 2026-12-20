"""Server configuration for the Artisan MCP server.

Env names are pinned per field with ``validation_alias``. The ``artisan-mcp``
CLI resolves ``--delta-root`` and repeatable ``--load-module`` flags against
the same environment variables before constructing ``ArtisanMCPConfig``.
"""

from __future__ import annotations

from typing import Annotated

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode


class ArtisanMCPConfig(BaseSettings):
    """Server configuration; env names pinned explicitly per field.

    Attributes:
        delta_root: Delta Lake root the store-reading tools resolve. From
            ``ARTISAN_DELTA_ROOT``. Unset yields the ``delta_root_unset``
            envelope at the first store-reading tool call.
        files_root: Optional managed-files root for externally backed artifacts.
            From ``ARTISAN_FILES_ROOT``.
        load_modules: Extra dotted op modules to import at discovery, on top
            of the curator builtins. From the comma-separated
            ``ARTISAN_LOAD_MODULES``.
        enable_skills: Whether to attach FastMCP's ``SkillsDirectoryProvider``
            over concrete installed skill roots. From ``ARTISAN_MCP_ENABLE_SKILLS``.
    """

    delta_root: str | None = Field(default=None, validation_alias="ARTISAN_DELTA_ROOT")
    files_root: str | None = Field(default=None, validation_alias="ARTISAN_FILES_ROOT")
    load_modules: Annotated[list[str], NoDecode] = Field(
        default_factory=list, validation_alias="ARTISAN_LOAD_MODULES"
    )
    enable_skills: bool = Field(
        default=True, validation_alias="ARTISAN_MCP_ENABLE_SKILLS"
    )

    @field_validator("load_modules", mode="before")
    @classmethod
    def _split_modules(cls, value: object) -> object:
        """Parse the comma-separated ``ARTISAN_LOAD_MODULES`` into a list.

        ``NoDecode`` hands the raw env string to this validator instead of
        JSON-decoding it (a comma list is not JSON). Matches the comma
        convention that ``registry.discover`` already applies to the same
        variable.
        """
        if isinstance(value, str):
            return [module.strip() for module in value.split(",") if module.strip()]
        return value
