"""``artisan-mcp`` console script with lazy optional dependencies."""

from __future__ import annotations

import json
import sys
from enum import Enum
from typing import TYPE_CHECKING, Any

from artisan_mcp import _MCP_EXTRA_MESSAGE

if TYPE_CHECKING:
    from collections.abc import Sequence


class Transport(str, Enum):
    """Supported MCP transports."""

    STDIO = "stdio"
    HTTP = "http"


def _build_app() -> Any:
    """Create the Typer app only when the console entry point runs."""
    import typer

    app = typer.Typer(
        add_completion=False,
        help="Run the read-only Artisan MCP server.",
    )

    @app.callback(invoke_without_command=True)
    def serve(
        delta_root: str | None = typer.Option(
            None,
            "--delta-root",
            help=(
                "Delta Lake root the store-reading tools read. Overrides ARTISAN_DELTA_ROOT."
            ),
        ),
        files_root: str | None = typer.Option(
            None,
            "--files-root",
            help=(
                "Managed artifact carrier root for FileRefArtifact reads. Overrides ARTISAN_FILES_ROOT."
            ),
        ),
        load_module: list[str] | None = typer.Option(
            None,
            "--load-module",
            help=(
                "Installed trusted application or operation module to load "
                "(repeatable). Merges with ARTISAN_LOAD_MODULES."
            ),
        ),
        enable_skills: bool | None = typer.Option(
            None,
            "--enable-skills/--no-enable-skills",
            help="Expose installed skills as skill:// MCP resources (overrides ARTISAN_MCP_ENABLE_SKILLS).",
        ),
        transport: Transport = typer.Option(
            Transport.STDIO,
            "--transport",
            help="MCP transport: 'stdio' (default) or 'http'.",
        ),
        print_config: bool = typer.Option(
            False,
            "--print-config",
            help="Print the resolved configuration as JSON and exit.",
        ),
    ) -> None:
        """Resolve configuration from flags and environment, then run."""
        from artisan.storage.io.retained_store import require_local_storage
        from artisan.utils.application_modules import resolve_application_modules
        from artisan_mcp.config import ArtisanMCPConfig
        from artisan_mcp.server import build_mcp_app

        resolved_modules = list(resolve_application_modules(load_module))
        overrides: dict[str, Any] = {"ARTISAN_LOAD_MODULES": resolved_modules}
        if delta_root is not None:
            overrides["ARTISAN_DELTA_ROOT"] = delta_root
        if files_root is not None:
            overrides["ARTISAN_FILES_ROOT"] = files_root
        if enable_skills is not None:
            overrides["ARTISAN_MCP_ENABLE_SKILLS"] = enable_skills
        config = ArtisanMCPConfig(**overrides)
        roots = tuple(
            value
            for value in (config.delta_root, config.files_root)
            if value is not None
        )
        if roots:
            try:
                require_local_storage(roots=roots)
            except ValueError as exc:
                typer.echo(str(exc), err=True)
                raise typer.Exit(code=1) from None
        if print_config:
            typer.echo(json.dumps(config.model_dump(), indent=2))
            return
        build_mcp_app(config).run(transport=transport.value)

    return app


def main(argv: Sequence[str] | None = None) -> None:
    """Entry point for the ``artisan-mcp`` console script."""
    try:
        app = _build_app()
        app(args=list(argv) if argv is not None else None)
    except ModuleNotFoundError as exc:
        if exc.name not in {"typer", "fastmcp", "pydantic_settings"}:
            raise
        sys.stderr.write(_MCP_EXTRA_MESSAGE + "\n")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
