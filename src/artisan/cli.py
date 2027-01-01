"""Artisan command-line interface.

Expose operation discovery and execution, store inspection, diagnostic boundary
replay, selected-publication repair, and cleanup of unused prepared environments.
Providers own software preparation.
Use ``artisan --help`` and subcommand help for available commands and flags.

Heavy artisan imports are deferred into the command functions so
``--help`` and argument errors stay fast. Under ``--json``, handled
failures serialize as ``ArtisanError.to_dict()`` envelopes on stdout
with exit code 1 — the CLI is a machine-read boundary per the
error-envelope policy.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from artisan._cli_output import _diagnostics_to_stderr

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

    from artisan.errors import ArtisanError
    from artisan.execution.environments.container_runtime import DockerRuntime
    from artisan.operations.base.operation_definition import OperationDefinition
    from artisan.schemas.execution.storage_config import StorageConfig


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for the ``artisan`` console script."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="artisan", description="Artisan computational framework CLI"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    op_parser = sub.add_parser("op", help="Operation commands")
    op_sub = op_parser.add_subparsers(dest="op_command", required=True)

    op_list = op_sub.add_parser("list", help="List registered operations")
    op_list.add_argument(
        "--kind",
        choices=["creator", "curator", "composite"],
        help="Restrict to one definition kind",
    )
    op_list.add_argument(
        "--query", help="Substring match on name or description (case-insensitive)"
    )
    _add_load_module_arg(
        op_list,
        help_text="Load an installed trusted application or operation module (repeatable)",
    )
    op_list.add_argument("--json", action="store_true", help="Emit JSON")
    op_list.set_defaults(func=_op_list)

    describe = op_sub.add_parser("describe", help="Full metadata for one operation")
    describe.add_argument(
        "operation",
        help="Registered operation/composite name or Python class name",
    )
    describe.add_argument(
        "--params",
        default=None,
        help="Parameters JSON object for composite compilation",
    )
    _add_load_module_arg(
        describe,
        help_text="Load an installed trusted application or operation module (repeatable)",
    )
    describe.add_argument("--json", action="store_true", help="Emit JSON")
    describe.set_defaults(func=_op_describe)

    run = op_sub.add_parser(
        "run",
        help="Run execute_function() for an operation with run_function_as_command=True",
    )
    run.add_argument(
        "target", help="Op class as module:Qualname (e.g. 'mypkg.ops:EmbedSequences')"
    )
    run.add_argument("--params", default="{}", help="Nested Params model as JSON")
    run.add_argument(
        "--inputs", default="{}", help="Prepared inputs as JSON (role -> path(s))"
    )
    run.add_argument(
        "--execute-dir",
        default=None,
        help="Directory for output files (defaults to the working directory)",
    )
    run.set_defaults(func=_op_run)

    runs = sub.add_parser("runs", help="List persisted pipeline runs")
    _add_store_args(runs)
    runs.set_defaults(func=_runs)

    status = sub.add_parser("status", help="Show current step progress and run status")
    _add_store_args(status)
    status.add_argument(
        "--run", help="Pipeline run id (defaults to the most recent run)"
    )
    status.set_defaults(func=_status)

    failures = sub.add_parser(
        "failures",
        help="Failure report — every failure and its reason (--json for full text)",
    )
    _add_store_args(failures)
    failures.add_argument("--run", help="Filter to one pipeline run id")
    failures.set_defaults(func=_failures)

    provenance = sub.add_parser(
        "provenance", help="Provenance edges around one artifact"
    )
    provenance.add_argument("artifact_id", help="Artifact to walk from")
    _add_store_args(provenance)
    provenance.add_argument(
        "--direction",
        choices=["backward", "forward"],
        default="backward",
        help="Walk toward ancestors (backward) or descendants (forward)",
    )
    provenance.add_argument(
        "--depth", type=int, default=3, help="Maximum hops from the artifact"
    )
    provenance.set_defaults(func=_provenance)

    reuse = sub.add_parser(
        "reuse",
        help="Explain why a step's units ran instead of reusing an earlier attempt",
    )
    reuse.add_argument("pipeline_run_id", metavar="RUN_ID", help="Pipeline run id")
    _add_store_args(reuse)
    reuse.add_argument(
        "--step",
        default=None,
        help="Step name or step number (defaults to the most recent step in the run; only one step is shown)",
    )
    reuse.add_argument("--step-name", default=None, help="Filter by exact step name")
    reuse.add_argument(
        "--step-number", type=int, default=None, help="Filter by step number"
    )
    reuse.add_argument(
        "--step-run-id", default=None, help="Filter by exact step attempt id"
    )
    reuse.set_defaults(func=_reuse)

    execution = sub.add_parser("execution", help="Execution diagnostics")
    execution_sub = execution.add_subparsers(dest="execution_command", required=True)
    replay = execution_sub.add_parser(
        "replay", help="Replay one committed execution unit"
    )
    replay.add_argument("execution_run_id")
    replay.add_argument(
        "--operation",
        default=None,
        metavar="MODULE:CLASS",
        help="Explicit operation or composite class (defaults to the recorded definition)",
    )
    replay.add_argument(
        "--definition", action="append", default=[], metavar="MODULE:CLASS"
    )
    _add_store_args(replay)
    replay.add_argument("--debug-root", required=True)
    replay.add_argument("--staging-root")
    replay.add_argument("--local-runner", action="store_true")
    replay.add_argument(
        "--worker-manifest",
        type=Path,
        default=None,
        metavar="PATH",
        help="Path to pixi.toml or pyproject.toml defining the worker Pixi environment",
    )
    replay.add_argument(
        "--worker-env",
        default=None,
        metavar="NAME",
        help="Pixi environment name inside --worker-manifest (defaults to 'default')",
    )
    replay.add_argument(
        "--extra-package",
        action="append",
        default=[],
        type=Path,
        metavar="PATH",
        help="PEP 517 package directory layered onto the worker environment (repeatable)",
    )
    replay.add_argument(
        "--runtime",
        action="append",
        default=[],
        metavar="KEY=ENV_NAME",
        help="Supply a captured runtime value from an environment variable",
    )
    replay.add_argument("--allow-code-change", action="store_true")
    replay.set_defaults(func=_execution_replay)

    inspect_exec = execution_sub.add_parser(
        "inspect",
        help="Inspect metadata, invocations, commands, tool output, and callbacks for one execution",
    )
    inspect_exec.add_argument("execution_run_id", help="Committed execution run id")
    _add_store_args(inspect_exec)
    inspect_exec.set_defaults(func=_execution_inspect)

    store_parser = sub.add_parser("store", help="Persisted store commands")
    store_sub = store_parser.add_subparsers(dest="store_command", required=True)
    repair = store_sub.add_parser(
        "repair", help="Inspect store integrity or repair staged commits"
    )
    _add_store_args(repair)
    repair.add_argument("--staging-root", required=True, help="Worker staging root")
    repair.add_argument(
        "--apply",
        action="store_true",
        help="Audit and finish already selected immutable publications",
    )
    repair.add_argument(
        "--preserve-staging",
        action="store_true",
        help="Keep staged files after verified commitment",
    )
    repair.set_defaults(func=_store_repair)

    abandon = store_sub.add_parser(
        "abandon-step",
        help="Abandon an unfinished step or resolve unknown ownership after confirmed termination",
    )
    _add_store_args(abandon)
    abandon.add_argument("--staging-root", required=True, help="Worker staging root")
    abandon.add_argument(
        "--step-run-id", required=True, help="Exact step attempt identifier"
    )
    abandon.add_argument(
        "--confirm-terminated",
        action="store_true",
        help="Attest that all local and remote worker processes for this step terminated",
    )
    abandon.add_argument(
        "--reason",
        required=True,
        help="Auditable reason for abandoning this step or resolving unknown ownership",
    )
    abandon.add_argument(
        "--skip-remote-check",
        action="store_true",
        help="Skip live Modal remote call verification before abandoning",
    )
    abandon.add_argument(
        "--take-over",
        action="store_true",
        help="Abandon the step even while another process holds the store. That "
        "process must be stopped and never allowed to continue",
    )
    abandon.set_defaults(func=_store_abandon_step)

    gc_cmd = store_sub.add_parser(
        "gc",
        help="Garbage-collect orphaned rows and unreferenced carrier files from a quiescent store",
    )
    _add_store_args(gc_cmd)
    gc_cmd.add_argument(
        "--dry-run",
        action="store_true",
        help="Report orphaned rows and files that would be removed without mutating the store",
    )
    gc_cmd.add_argument(
        "--vacuum",
        action="store_true",
        help="Also run Delta Lake VACUUM to reclaim obsolete Parquet files",
    )
    gc_cmd.set_defaults(func=_store_gc)

    modal_parser = sub.add_parser(
        "modal", help="Read-only Modal call inspection and explicit cancellation"
    )
    modal_sub = modal_parser.add_subparsers(dest="modal_command", required=True)
    modal_status = modal_sub.add_parser(
        "status",
        help="Compare local driver, remote Modal calls, callbacks, and store state",
    )
    _add_store_args(modal_status)
    modal_status.add_argument("--run", help="Filter to one pipeline run id")
    modal_status.add_argument("--step-run-id", help="Filter to one step attempt id")
    modal_status.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Per-call Modal RPC timeout in seconds",
    )
    modal_status.set_defaults(func=_modal_status)

    modal_cancel = modal_sub.add_parser(
        "cancel",
        help="Cancel recorded remote Modal calls for a step or run",
    )
    _add_store_args(modal_cancel)
    modal_cancel.add_argument("--run", help="Target pipeline run id")
    modal_cancel.add_argument("--step-run-id", help="Target step attempt id")
    modal_cancel.add_argument(
        "--terminate-containers",
        action="store_true",
        help="Terminate active remote containers immediately",
    )
    modal_cancel.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Per-call Modal RPC timeout in seconds",
    )
    modal_cancel.set_defaults(func=_modal_cancel)

    _add_env_commands(sub)
    _add_skills_commands(sub)
    return parser


def _add_env_commands(sub: Any) -> None:
    """Register maintenance of the prepared environment cache."""
    env = sub.add_parser("env", help="Prepared environment cache commands")
    commands = env.add_subparsers(dest="env_command", required=True)
    prune = commands.add_parser(
        "prune", help="Remove prepared environments that have not been used recently"
    )
    prune.add_argument(
        "--older-than",
        type=_parse_days,
        metavar="DAYS",
        help="Remove environments unused for longer than this, such as 30d (default: 14d)",
    )
    prune.add_argument(
        "--dry-run", action="store_true", help="Only show what would be removed"
    )
    prune.add_argument(
        "--retired",
        action="store_true",
        help="Also remove every environment of earlier cache layouts, whatever its age; "
        "an older Artisan may still be using them",
    )
    prune.add_argument(
        "--images",
        action="store_true",
        help="Also remove Docker images that this cache prepared before the cutoff, "
        "even if they were used since",
    )
    prune.add_argument(
        "--cache-root",
        type=Path,
        help="Environment cache to clean (default: the cache that LocalRunner uses)",
    )
    prune.add_argument("--json", action="store_true", help="Emit JSON")
    prune.set_defaults(func=_env_prune)


def _parse_days(value: str) -> timedelta:
    """Parse a whole number of days written as ``14d``."""
    if not re.fullmatch(r"[0-9]{1,5}d", value):
        msg = f"expected a number of days such as 14d, not {value!r}"
        raise argparse.ArgumentTypeError(msg)
    return timedelta(days=int(value[:-1]))


def _add_skills_commands(sub: Any) -> None:
    """Register cross-agent skill discovery, sync, and validation commands."""
    skills = sub.add_parser(
        "skills", help="Discover, inspect, sync, and validate installed skills"
    )
    commands = skills.add_subparsers(dest="skills_command", required=True)

    skills_list = commands.add_parser("list", help="List installed skills")
    skills_list.add_argument(
        "--target-dir",
        type=Path,
        default=None,
        help=(
            "Workspace skill directory to check sync status against "
            "(default: .agents/skills); --claude and --windsurf projections "
            "are resolved relative to the workspace root containing "
            "--target-dir, not cwd"
        ),
    )
    skills_list.add_argument("--json", action="store_true", help="Emit JSON")
    skills_list.set_defaults(func=_skills_command)

    skills_show = commands.add_parser(
        "show", help="Print SKILL.md or a reference topic from an installed skill"
    )
    skills_show.add_argument("name", help="Installed skill name")
    skills_show.add_argument(
        "--topic",
        default=None,
        help="Reference stem or topic name (defaults to SKILL.md)",
    )
    skills_show.add_argument("--json", action="store_true", help="Emit JSON")
    skills_show.set_defaults(func=_skills_command)

    skills_sync = commands.add_parser(
        "sync", help="Materialize installed skills into the workspace"
    )
    skills_sync.add_argument(
        "--target-dir",
        type=Path,
        default=None,
        help=(
            "Canonical managed directory (default: .agents/skills); "
            "--claude and --windsurf projections are anchored relative to "
            "the workspace root containing --target-dir, not cwd"
        ),
    )
    skills_sync.add_argument(
        "--claude",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Enable or disable .claude/skills projections (sticky once enabled)",
    )
    skills_sync.add_argument(
        "--windsurf",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Enable or disable .windsurf/skills projections (sticky once enabled)",
    )
    skills_sync.add_argument(
        "--all-agents",
        action="store_true",
        help="Enable all supported agent projections (.claude/skills, .windsurf/skills)",
    )
    mode_group = skills_sync.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--copy",
        dest="copy",
        action="store_true",
        default=None,
        help="Materialize projections as copied files instead of relative symlinks",
    )
    mode_group.add_argument(
        "--symlink",
        dest="copy",
        action="store_false",
        default=None,
        help="Materialize projections as relative symlinks (default)",
    )
    skills_sync.add_argument(
        "--check",
        action="store_true",
        help="Verify workspace skills match installed packages without writing files",
    )
    skills_sync.add_argument(
        "--force",
        action="store_true",
        help="Adopt colliding unmanaged directories in target or projection paths",
    )
    skills_sync.add_argument("--json", action="store_true", help="Emit JSON")
    skills_sync.set_defaults(func=_skills_command)

    skills_validate = commands.add_parser(
        "validate", help="Validate skill frontmatter, links, and layout"
    )
    skills_validate.add_argument(
        "path", type=Path, help="Skill directory or parent skills/ directory"
    )
    skills_validate.add_argument("--json", action="store_true", help="Emit JSON")
    skills_validate.set_defaults(func=_skills_command)


def _skills_command(args: argparse.Namespace) -> int:
    """Enter the skills CLI handler lazily after parsing."""
    from artisan.skills._cli import run_skills_command

    return run_skills_command(args)


def _add_load_module_arg(parser: argparse.ArgumentParser, *, help_text: str) -> None:
    """Add repeatable ``--load-module`` authorization flag."""
    parser.add_argument(
        "--load-module",
        action="append",
        default=[],
        metavar="MODULE",
        help=help_text,
    )


def _add_store_args(parser: argparse.ArgumentParser) -> None:
    """Add shared store-location and JSON-output flags."""
    parser.add_argument(
        "--delta-root",
        default=None,
        help="Delta Lake root (falls back to ARTISAN_DELTA_ROOT)",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON")
    parser.add_argument("--files-root", help="Configured managed artifact carrier root")
    parser.add_argument("--storage-config", type=Path, help="StorageConfig JSON file")
    _add_load_module_arg(
        parser,
        help_text="Load an installed trusted application before reading the store (repeatable)",
    )


def _emit(
    args: argparse.Namespace,
    payload_fn: Callable[[], Any],
    *,
    bootstrap_store: bool = True,
    format_human: Callable[[Any], str] | None = None,
) -> int:
    """Run a command body; serialize the result, or the error envelope.

    ``FileNotFoundError`` from store-reading bodies wraps into a
    ``STORE_NOT_FOUND`` envelope: pointing at an empty or wrong root is an
    input error, not a bug. Other non-Artisan exceptions propagate as
    tracebacks.
    """
    from artisan.errors import ArtisanError, ErrorCode

    try:
        with _diagnostics_to_stderr():
            if bootstrap_store and hasattr(args, "load_module"):
                from artisan.registry.discovery import bootstrap_applications
                from artisan.utils.application_modules import (
                    resolve_application_modules,
                )

                args.application_modules = resolve_application_modules(args.load_module)
                bootstrap_applications(
                    args.application_modules, purpose="CLI store access"
                )
            payload = payload_fn()
            rendered = (
                format_human(payload)
                if not args.json and format_human is not None
                else _render(payload, json_mode=args.json)
            )
    except FileNotFoundError as exc:
        err = ArtisanError(
            ErrorCode.STORE_NOT_FOUND,
            str(exc),
            error_type="io",
            hint="no Delta tables at this root — check --delta-root / ARTISAN_DELTA_ROOT",
        )
        err.__cause__ = exc
        return _emit_error(args, err)
    except ArtisanError as exc:
        return _emit_error(args, exc)
    sys.stdout.write(rendered + "\n")
    return 0


def _emit_error(args: argparse.Namespace, exc: ArtisanError) -> int:
    """Write the failure: envelope JSON on stdout under ``--json``, else stderr."""
    if args.json:
        sys.stdout.write(json.dumps(exc.to_dict()) + "\n")
    else:
        hint = f"Hint: {exc.envelope.hint}\n" if exc.envelope.hint else ""
        sys.stderr.write(f"{exc}\n{hint}")
    return 1


def _render(payload: Any, *, json_mode: bool) -> str:
    """Serialize a command payload for stdout.

    JSON mode: Pydantic model → its dump; list of models →
    ``{"items": [...]}``; DataFrame → ``{"items": to_dicts()}``
    (``default=str`` covers Datetime columns). Human mode: DataFrames
    render as Polars tables, registry summaries as aligned lines,
    models as indented JSON.
    """
    import polars as pl
    from pydantic import BaseModel

    if json_mode:
        if isinstance(payload, pl.DataFrame):
            data: Any = {"items": payload.to_dicts()}
        elif isinstance(payload, BaseModel):
            data = payload.model_dump(mode="json")
        else:
            data = {"items": [item.model_dump(mode="json") for item in payload]}
        return json.dumps(data, default=str)
    if isinstance(payload, pl.DataFrame):
        return str(payload)
    if isinstance(payload, BaseModel):
        format_text = getattr(payload, "format_text", None)
        if callable(format_text):
            return str(format_text())
        return json.dumps(payload.model_dump(), indent=2, default=str)
    lines = [f"{s.name:<32} {s.kind:<10} {s.description}" for s in payload]
    return "\n".join(lines) if lines else "(no operations registered)"


def _require_delta_root(args: argparse.Namespace) -> str:
    """Resolve the Delta root from ``--delta-root`` or the environment."""
    root = args.delta_root or os.environ.get("ARTISAN_DELTA_ROOT")
    if not root:
        from artisan.errors import ArtisanError, ErrorCode

        raise ArtisanError(
            ErrorCode.DELTA_ROOT_UNSET,
            "no Delta root given",
            error_type="config",
            hint="pass --delta-root or set ARTISAN_DELTA_ROOT",
        )
    return root


def _op_list(args: argparse.Namespace) -> int:
    """List registered operations (``OperationSummary`` rows)."""

    def payload() -> Any:
        from artisan import registry
        from artisan.utils.application_modules import resolve_application_modules

        modules = resolve_application_modules(args.load_module)
        registry.discover(modules, include_environment=False)
        return registry.list_operations(kind=args.kind, query=args.query)

    return _emit(args, payload, bootstrap_store=False)


def _op_describe(args: argparse.Namespace) -> int:
    """Full ``OperationMetadata`` for one definition."""

    def payload() -> Any:
        from pydantic import ValidationError

        from artisan import registry
        from artisan.errors import ArtisanError, ErrorCode
        from artisan.utils.application_modules import resolve_application_modules

        parsed_params = _parse_cli_params(args.params)
        modules = resolve_application_modules(args.load_module)
        registry.discover(modules, include_environment=False)
        try:
            if parsed_params is not None:
                return registry.describe(args.operation, params=parsed_params)
            return registry.describe(args.operation)
        except ArtisanError as exc:
            if (
                not modules
                and exc.code == ErrorCode.UNKNOWN_OPERATION
                and exc.envelope.hint
                and "--load-module" in exc.envelope.hint
                and "artisan.operations.examples" not in exc.envelope.hint
            ):
                exc.envelope.hint = (
                    "If this operation lives in an unloaded module, pass "
                    "--load-module <module> (e.g. --load-module "
                    "artisan.operations.examples for built-in examples)."
                )
            raise
        except (ValidationError, ValueError, TypeError) as exc:
            raise ArtisanError(
                ErrorCode.PARAM_TYPE_MISMATCH,
                str(exc),
                error_type="validation",
                operation_name=args.operation,
                field="params",
                hint="Pass valid parameters matching the operation's Params schema with --params.",
            ) from exc

    return _emit(args, payload, bootstrap_store=False)


def _parse_cli_params(raw_params: str | None) -> dict[str, Any] | None:
    """Parse an optional ``--params`` JSON object into a dict."""
    if raw_params is None:
        return None
    from artisan.errors import ArtisanError, ErrorCode

    try:
        parsed = json.loads(raw_params)
    except ValueError as exc:
        raise ArtisanError(
            ErrorCode.PARAM_TYPE_MISMATCH,
            f"Invalid JSON for --params: {exc}",
            error_type="validation",
            field="params",
            hint="Pass a valid JSON object for --params.",
        ) from exc
    if not isinstance(parsed, dict):
        raise ArtisanError(
            ErrorCode.PARAM_TYPE_MISMATCH,
            "--params must be a JSON object",
            error_type="validation",
            field="params",
            hint='Pass a JSON object (e.g. \'{"key": "value"}\').',
        )
    return parsed


def _runs(args: argparse.Namespace) -> int:
    """List persisted pipeline runs from the steps table."""

    def payload() -> Any:
        from artisan.orchestration.run_history import list_runs

        return list_runs(
            _require_delta_root(args),
            files_root=args.files_root,
            storage=_storage_config(args),
        )

    return _emit(args, payload)


def _format_status_human(status: Any) -> str:
    """Render a compact human-readable table for ``artisan status``."""
    from artisan.orchestration.run_status import format_step_progress

    run_header = (
        f"Run: {status.pipeline_run_id} ({status.run_name})"
        if status.run_name is not None
        else f"Run: {status.pipeline_run_id}"
    )
    status_label = status.status.value if status.status is not None else "unknown"
    if status.has_failures:
        status_label += " [has failures]"
    started = status.started_at or "-"
    ended = status.ended_at or ("running" if status.status is not None else "-")
    summary_line = (
        f"Status: {status_label}  Steps: {status.step_count}  "
        f"Started: {started}  Ended: {ended}"
    )
    lines = [run_header, summary_line]
    if not status.steps:
        lines.append("(no steps recorded)")
    else:
        headers = ("step", "step_name", "status", "progress", "produced", "duration")
        rows: list[tuple[str, str, str, str, str, str]] = []
        for step in status.steps:
            progress = format_step_progress(step)
            status_cell = step.status.value
            if step.skip_reason:
                status_cell += f" ({step.skip_reason})"
            if step.cancellation_status is not None:
                cancel_note = f"cancel:{step.cancellation_status.value}"
                if step.ownership_resolved and progress == "-":
                    cancel_note += ", resolved"
                status_cell += f" [{cancel_note}]"
            rows.append(
                (
                    str(step.step_number),
                    step.step_name,
                    status_cell,
                    progress,
                    step.produced,
                    step.duration,
                )
            )
        widths = [
            max(len(headers[i]), *(len(row[i]) for row in rows))
            for i in range(len(headers))
        ]
        lines.append("")
        lines.append(
            "  ".join(headers[i].ljust(widths[i]) for i in range(len(headers))).rstrip()
        )
        lines.append("  ".join("-" * widths[i] for i in range(len(headers))))
        for row in rows:
            lines.append(
                "  ".join(row[i].ljust(widths[i]) for i in range(len(headers))).rstrip()
            )
    lines.append("")
    lines.append(
        "Use --json or Python run_status() for full per-step diagnostics "
        "(step_run_id, cache_reuse, active_progress)."
    )
    return "\n".join(lines)


def _status(args: argparse.Namespace) -> int:
    """Show run rollup, Layer A unit progress, and bounded Layer B heartbeats."""

    def payload() -> Any:
        from artisan.errors import ArtisanError, ErrorCode
        from artisan.orchestration.run_history import list_runs
        from artisan.orchestration.run_status import run_status

        delta_root = _require_delta_root(args)
        storage = _storage_config(args)
        run_id = args.run
        if not run_id:
            runs_df = list_runs(delta_root, files_root=args.files_root, storage=storage)
            if runs_df.is_empty():
                raise ArtisanError(
                    ErrorCode.STORE_NOT_FOUND,
                    "No pipeline runs recorded in this store",
                    error_type="io",
                )
            run_id = str(runs_df["pipeline_run_id"][0])
        return run_status(
            delta_root,
            run_id,
            files_root=args.files_root,
            storage=storage,
        )

    return _emit(args, payload, format_human=_format_status_human)


def _format_failures_table(frame: Any) -> str:
    """Render failure triage tables without truncating IDs, errors, or log paths."""
    import polars as pl

    with pl.Config(fmt_str_lengths=200, tbl_cols=-1, tbl_width_chars=1000):
        return str(frame)


def _failures(args: argparse.Namespace) -> int:
    """Failure report with deserialized envelope columns."""

    def payload() -> Any:
        from artisan.visualization.inspect import inspect_failures

        storage = _storage_config(args)
        return inspect_failures(
            _require_delta_root(args),
            pipeline_run_id=args.run,
            files_root=args.files_root,
            fs=storage.filesystem(),
            storage_options=storage.delta_storage_options(),
        )

    return _emit(args, payload, format_human=_format_failures_table)


def _provenance(args: argparse.Namespace) -> int:
    """Bounded provenance edge list around one artifact."""

    def payload() -> Any:
        from artisan.errors import ArtisanError, ErrorCode
        from artisan.provenance import provenance_edges

        delta_root = _require_delta_root(args)
        storage = _storage_config(args)
        result = provenance_edges(
            delta_root,
            args.artifact_id,
            direction=args.direction,
            depth=args.depth,
            files_root=args.files_root,
            storage=storage,
        )
        if result.artifact_type is None:
            raise ArtisanError(
                ErrorCode.OUTCOME_SELECTION_INVALID,
                f"Artifact {args.artifact_id!r} was not found in committed store outputs",
                error_type="validation",
                field="artifact_id",
                hint=(
                    "Verify the artifact ID exists in this store and check for "
                    "truncated IDs."
                ),
            )
        return result

    return _emit(args, payload)


def _format_default_reuse(explanation: Any) -> str:
    """Note which step was selected when ``artisan reuse`` defaulted to the latest step."""
    header = (
        f"Showing latest step by default: step {explanation.step_number} "
        f"({explanation.step_name}). Pass --step to inspect another step."
    )
    return f"{header}\n{_render(explanation, json_mode=False)}"


def _reuse(args: argparse.Namespace) -> int:
    """Explain why a step's units did not reuse an earlier attempt."""
    defaulted_step = (
        args.step is None
        and args.step_name is None
        and args.step_number is None
        and args.step_run_id is None
    )

    def payload() -> Any:
        from artisan.errors import ArtisanError, ErrorCode
        from artisan.visualization.reuse import explain_reuse

        step_name = args.step_name
        step_number = args.step_number
        if args.step is not None:
            if step_name is not None or step_number is not None:
                raise ArtisanError(
                    ErrorCode.PARAM_TYPE_MISMATCH,
                    "Pass either --step or --step-name/--step-number, not both",
                    error_type="validation",
                    field="step",
                )
            if args.step.isdigit():
                step_number = int(args.step)
            else:
                step_name = args.step
        storage = _storage_config(args)
        return explain_reuse(
            _require_delta_root(args),
            args.pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=args.step_run_id,
            files_root=args.files_root,
            storage=storage,
        )

    return _emit(
        args,
        payload,
        format_human=_format_default_reuse if defaulted_step else None,
    )


@contextmanager
def _suppress_replay_display() -> Iterator[None]:
    """Suppress PipelineManager terminal progress during ``--json`` replay."""
    artisan_logger = logging.getLogger("artisan")
    null_handler = logging.NullHandler()
    artisan_logger.addHandler(null_handler)
    try:
        yield
    finally:
        artisan_logger.removeHandler(null_handler)


def _resolve_cli_replay_definition(spec: str) -> Any:
    """Resolve one explicit CLI ``module:qualname`` replay definition with an actionable hint."""
    from artisan.errors import ArtisanError, ErrorCode
    from artisan.registry.resolve import resolve_definition

    try:
        return resolve_definition(spec)
    except (ImportError, AttributeError, TypeError, ValueError) as exc:
        module_part = spec.partition(":")[0].strip()
        top_pkg = module_part.split(".", 1)[0] if module_part else ""
        hint_parts = [f"Could not import {spec!r}."]
        if top_pkg:
            hint_parts.append(
                f"Run replay from an environment with package {top_pkg!r} installed "
                f"(and pass --load-module {top_pkg} if it registers application types)."
            )
        raise ArtisanError(
            ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
            f"Explicit replay definition {spec!r} could not be loaded: {exc}",
            error_type="config",
            hint=" ".join(hint_parts),
        ) from None


def _build_replay_runner(
    args: argparse.Namespace,
    *,
    delta_root: str,
    storage: StorageConfig,
    operation: Any,
    definitions: tuple[Any, ...],
) -> Any:
    """Validate worker-environment flags and build the requested replay runner."""
    from artisan.errors import ArtisanError, ErrorCode
    from artisan.orchestration.replay import prepare_local_replay_runner
    from artisan.orchestration.runners import LocalRunner
    from artisan.schemas.operation_config.environment import Environment

    if args.worker_manifest is None:
        if args.worker_env is not None or args.extra_package:
            raise ArtisanError(
                ErrorCode.REPLAY_CONFIGURATION_INVALID,
                "--worker-env and --extra-package require --worker-manifest",
                error_type="config",
                hint=(
                    "Pass --worker-manifest <path/to/pixi.toml> alongside "
                    "--worker-env or --extra-package."
                ),
            )
        return LocalRunner() if args.local_runner else None

    manifest = args.worker_manifest.resolve()
    if not manifest.is_file():
        raise ArtisanError(
            ErrorCode.REPLAY_CONFIGURATION_INVALID,
            f"--worker-manifest file does not exist: {manifest}",
            error_type="config",
            hint="Pass an existing pixi.toml or pyproject.toml file to --worker-manifest.",
        )
    extra_packages: list[Path] = []
    for pkg in args.extra_package:
        resolved_pkg = pkg.resolve()
        if not resolved_pkg.is_dir():
            raise ArtisanError(
                ErrorCode.REPLAY_CONFIGURATION_INVALID,
                f"--extra-package directory does not exist: {resolved_pkg}",
                error_type="config",
                hint="Pass an existing PEP 517 package directory to --extra-package.",
            )
        extra_packages.append(resolved_pkg)
    try:
        env = Environment.from_pixi(
            manifest,
            name=args.worker_env or "default",
            extra_packages=extra_packages,
        )
    except (FileNotFoundError, ValueError) as exc:
        raise ArtisanError(
            ErrorCode.REPLAY_CONFIGURATION_INVALID,
            str(exc),
            error_type="config",
        ) from exc
    return prepare_local_replay_runner(
        args.execution_run_id,
        delta_root=delta_root,
        runner=LocalRunner(environment=env),
        operation=operation,
        definitions=definitions,
        application_modules=args.application_modules,
        files_root=args.files_root,
        storage=storage,
    )


def _execution_replay(args: argparse.Namespace) -> int:
    """Emit one diagnostic boundary result using explicit trusted definitions."""
    from artisan.orchestration import replay_execution
    from artisan.schemas.orchestration.step_lifecycle import StepStatus

    outcome = None

    def payload() -> Any:
        nonlocal outcome
        delta_root = _require_delta_root(args)
        storage = _storage_config(args)
        runtime = _runtime_replacements(args.runtime)
        operation = (
            _resolve_cli_replay_definition(args.operation)
            if args.operation is not None
            else None
        )
        definitions = tuple(
            _resolve_cli_replay_definition(item) for item in args.definition
        )
        step_runner = _build_replay_runner(
            args,
            delta_root=delta_root,
            storage=storage,
            operation=operation,
            definitions=definitions,
        )
        display_guard = _suppress_replay_display() if args.json else nullcontext()
        with display_guard:
            outcome = replay_execution(
                args.execution_run_id,
                delta_root=delta_root,
                files_root=args.files_root,
                storage=storage,
                operation=operation,
                definitions=definitions,
                application_modules=args.application_modules,
                step_runner=step_runner,
                runtime_replacements=runtime,
                allow_code_change=args.allow_code_change,
                working_root=Path(args.debug_root).resolve(),
                staging_root=args.staging_root,
            )
        return outcome

    code = _emit(args, payload)
    if code == 0 and outcome is not None:
        return int(
            outcome.step_result.status != StepStatus.SUCCEEDED
            or outcome.diagnostic_status != "complete"
        )
    return code


def _tail_tool_output(
    text: str, *, max_lines: int = 40, max_bytes: int = 4096
) -> tuple[str, int, int]:
    """Return ``(shown, omitted_lines, omitted_bytes)`` tail-bounded for human output."""
    encoded = text.encode("utf-8")
    all_lines = text.splitlines()
    if len(all_lines) <= max_lines and len(encoded) <= max_bytes:
        return text, 0, 0
    kept: list[str] = []
    byte_total = 0
    for line in reversed(all_lines[-max_lines:]):
        line_bytes = len(line.encode("utf-8")) + (1 if kept else 0)
        if kept and byte_total + line_bytes > max_bytes:
            break
        if not kept and line_bytes > max_bytes:
            tail = line.encode("utf-8")[-max_bytes:].decode("utf-8", errors="ignore")
            kept.append(tail)
            byte_total = len(tail.encode("utf-8"))
            break
        kept.append(line)
        byte_total += line_bytes
    kept.reverse()
    shown = "\n".join(kept)
    omitted_lines = max(0, len(all_lines) - len(kept))
    omitted_bytes = max(0, len(encoded) - len(shown.encode("utf-8")))
    return shown, omitted_lines, omitted_bytes


def _format_execution_inspect_human(inspection: Any) -> str:
    """Render a compact human-readable report for ``artisan execution inspect``."""
    duration = (
        f"{inspection.duration_seconds:.3f}s"
        if inspection.duration_seconds is not None
        else "-"
    )
    status_line = inspection.status
    if inspection.outcome is not None:
        status_line += f"  outcome={inspection.outcome}"
    if inspection.cleanup is not None:
        status_line += f"  cleanup={inspection.cleanup}"
    diag_line = inspection.diagnostics_status
    if inspection.omitted_invocations:
        diag_line += f" ({inspection.omitted_invocations} invocations omitted)"
    lines = [
        f"Execution:   {inspection.execution_run_id}",
        f"Run:         {inspection.pipeline_run_id}",
        f"Step:        {inspection.step_number} ({inspection.step_name})  "
        f"attempt={inspection.step_run_id}  unit={inspection.unit_index}",
        f"Operation:   {inspection.operation_name} ({inspection.operation_class})",
        f"Status:      {status_line}",
        f"Backend:     {inspection.compute_backend}",
        f"Duration:    {duration}",
        f"Diagnostics: {diag_line}",
    ]
    if inspection.error:
        lines.append(f"Error:       {inspection.error}")
    if inspection.gpu_host is not None:
        gpu = inspection.gpu_host
        models = ", ".join(gpu.device_models) if gpu.device_models else "GPU"
        lines.append(
            f"GPU:         {gpu.device_count}x {models} (driver {gpu.driver_version})"
        )
    if inspection.execution_resources is not None:
        res = inspection.execution_resources
        lines.append(
            f"Resources:   provider={res.provider}, cpu={res.milli_cpu}m, "
            f"mem={res.memory_mb}MB, gpu={res.gpu_count}x{res.gpu_type}, "
            f"timeout={res.timeout_seconds}s, image={res.image_id}"
        )

    lines.append("")
    if not inspection.invocations:
        state = (
            "unavailable" if inspection.diagnostics_status == "unavailable" else "none"
        )
        lines.append(f"Invocations: {state}")
    else:
        lines.append(f"Invocations ({len(inspection.invocations)}):")
        for inv in inspection.invocations:
            call_path = "/".join(inv.call_path) if inv.call_path else "<root>"
            outcome = "succeeded" if inv.succeeded else "failed"
            lines.append(
                f"  {call_path} — {inv.operation_name} v{inv.operation_version} "
                f"({outcome}, {inv.duration_seconds:.3f}s)"
            )
            if inv.phase or inv.error:
                phase_part = f"phase={inv.phase}  " if inv.phase else ""
                err_part = f"error={inv.error}" if inv.error else ""
                lines.append(f"    {phase_part}{err_part}".rstrip())
            recording = inv.commands
            if recording.commands:
                for cmd in recording.commands:
                    env_id = ", ".join(
                        f"{key}={val}"
                        for key, val in sorted(cmd.environment.identity.items())
                    )
                    env_desc = (
                        f"{cmd.environment.type} ({env_id})"
                        if env_id
                        else cmd.environment.type
                    )
                    argv = " ".join(cmd.requested_argv)
                    lines.append(
                        f"    Command [{cmd.invocation}.{cmd.sequence}] "
                        f"({cmd.outcome}, rc={cmd.returncode}, env={env_desc}): {argv}"
                    )
            elif recording.status != "complete":
                lines.append(f"    Commands: {recording.status}")
            else:
                lines.append("    Commands: none")
            if recording.omitted_commands:
                lines.append(f"    ({recording.omitted_commands} commands omitted)")
            if inv.tool_output:
                shown, omitted_lines, omitted_bytes = _tail_tool_output(inv.tool_output)
                lines.append("    Tool output:")
                if omitted_lines or omitted_bytes:
                    lines.append(
                        f"      ... ({omitted_lines} earlier lines / "
                        f"{omitted_bytes} bytes omitted; use --json for full output)"
                    )
                for output_line in shown.splitlines():
                    lines.append(f"      {output_line}")

    lines.append("")
    if not inspection.callbacks:
        lines.append("Callbacks: none")
    else:
        lines.append(f"Callbacks ({len(inspection.callbacks)}):")
        for cb in inspection.callbacks:
            cb_outcome = "succeeded" if cb.succeeded else "failed"
            cb_line = (
                f"  [{cb.selection_key}] {cb.operation_name} v{cb.operation_version} "
                f"({cb_outcome}, {cb.duration_seconds:.3f}s)"
            )
            if cb.error:
                cb_line += f"  error={cb.error}"
            lines.append(cb_line)

    lines.append("")
    lines.append(
        "Use --json or Python inspect_delivery_diagnostics() / inspect_commands() "
        "for full structured diagnostics."
    )
    return "\n".join(lines)


def _execution_inspect(args: argparse.Namespace) -> int:
    """Inspect metadata, commands, tool output, and callbacks for one execution."""

    def payload() -> Any:
        from artisan.storage.io.retained_store import open_configured_store
        from artisan.visualization.retained_inspect import retained_execution_inspection

        delta_root = _require_delta_root(args)
        storage = _storage_config(args)
        committer = open_configured_store(
            delta_root,
            files_root=args.files_root,
            storage=storage,
        )
        return retained_execution_inspection(committer, args.execution_run_id)

    return _emit(args, payload, format_human=_format_execution_inspect_human)


def _runtime_replacements(values: Sequence[str]) -> dict[str, str]:
    from artisan.errors import ArtisanError, ErrorCode

    replacements = {}
    for supplied in values:
        key, separator, variable = supplied.partition("=")
        if not separator or not key or not variable or key in replacements:
            raise ArtisanError(
                ErrorCode.REPLAY_CONFIGURATION_INVALID,
                "Replacements require unique KEY=ENV_NAME entries",
                error_type="config",
            )
        if variable not in os.environ:
            raise ArtisanError(
                ErrorCode.REPLAY_REPLACEMENT_REQUIRED,
                "A replacement environment variable is unset",
                error_type="config",
            )
        replacements[key] = os.environ[variable]
    return replacements


def _storage_config(args: argparse.Namespace) -> StorageConfig:
    from fsspec.utils import get_protocol

    from artisan.errors import ArtisanError, ErrorCode
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.storage.io.retained_store import require_local_storage

    delta_root = _require_delta_root(args)
    if args.storage_config is not None:
        storage = StorageConfig.model_validate_json(args.storage_config.read_text())
    else:
        protocol = get_protocol(delta_root)
        storage = StorageConfig(protocol="file" if protocol == "local" else protocol)
    roots = tuple(
        root
        for root in (
            delta_root,
            getattr(args, "files_root", None),
            getattr(args, "staging_root", None),
        )
        if root is not None
    )
    try:
        require_local_storage(storage, roots=roots)
    except ValueError as error:
        raise ArtisanError(
            ErrorCode.INCOMPATIBLE_STORE,
            str(error),
            error_type="config",
        ) from error
    return storage


def _store_repair(args: argparse.Namespace) -> int:
    """Inspect evidence or finish already selected immutable publications."""
    result: dict[str, Any] = {}

    def payload() -> Any:
        from artisan.storage.io.repair import repair_store

        storage = _storage_config(args)
        report = repair_store(
            delta_root=_require_delta_root(args),
            staging_root=args.staging_root,
            fs=storage.filesystem(),
            storage_options=storage.delta_storage_options(),
            apply=args.apply,
            preserve_staging=args.preserve_staging,
            files_root=args.files_root,
        )
        result["report"] = report
        return report

    exit_code = _emit(args, payload)
    report = result.get("report")
    if exit_code == 0 and report is not None and report.unresolved:
        return 1
    return exit_code


def _store_abandon_step(args: argparse.Namespace) -> int:
    """Abandon an unfinished step or resolve unknown ownership after confirmation."""

    def payload() -> Any:
        from artisan.errors import ArtisanError, ErrorCode
        from artisan.storage.io.repair import abandon_unfinished_step

        storage = _storage_config(args)
        try:
            return abandon_unfinished_step(
                _require_delta_root(args),
                step_run_id=args.step_run_id,
                staging_root=args.staging_root,
                confirmed_terminated=bool(args.confirm_terminated),
                reason=args.reason,
                files_root=args.files_root,
                storage=storage,
                verify_remote=not args.skip_remote_check,
                take_over=args.take_over,
            )
        except ValueError as exc:
            raise ArtisanError(
                ErrorCode.STORE_INTEGRITY_FAILED,
                str(exc),
                error_type="validation",
            ) from exc

    return _emit(args, payload)


def _store_gc(args: argparse.Namespace) -> int:
    """Garbage-collect orphaned rows and unreferenced carrier files."""

    def payload() -> Any:
        from dataclasses import asdict

        from artisan.storage.io.repair import gc_store

        storage = _storage_config(args)
        report = gc_store(
            delta_root=_require_delta_root(args),
            files_root=args.files_root,
            fs=storage.filesystem(),
            storage_options=storage.delta_storage_options(),
            vacuum=bool(args.vacuum),
            dry_run=bool(args.dry_run),
        )
        return asdict(report)

    def _emit_gc() -> int:
        from artisan.errors import ArtisanError

        try:
            with _diagnostics_to_stderr():
                if hasattr(args, "load_module"):
                    from artisan.registry.discovery import bootstrap_applications
                    from artisan.utils.application_modules import (
                        resolve_application_modules,
                    )

                    args.application_modules = resolve_application_modules(
                        args.load_module
                    )
                    bootstrap_applications(
                        args.application_modules, purpose="CLI store access"
                    )
                data = payload()
        except ArtisanError as exc:
            return _emit_error(args, exc)
        if args.json:
            sys.stdout.write(json.dumps(data) + "\n")
        else:
            sys.stdout.write(json.dumps(data, indent=2) + "\n")
        return 0

    return _emit_gc()


def _modal_status(args: argparse.Namespace) -> int:
    """Inspect live Modal calls alongside local driver hints and store state."""

    def payload() -> Any:
        from artisan.errors import ArtisanError, ErrorCode
        from artisan.modal.inspect import inspect_modal_run

        storage = _storage_config(args)
        try:
            return inspect_modal_run(
                _require_delta_root(args),
                pipeline_run_id=args.run,
                step_run_id=args.step_run_id,
                files_root=args.files_root,
                storage=storage,
                timeout_seconds=args.timeout,
            )
        except (RuntimeError, ValueError) as exc:
            raise ArtisanError(
                ErrorCode.STORE_INTEGRITY_FAILED,
                str(exc),
                error_type="config",
            ) from exc

    return _emit(args, payload)


def _modal_cancel(args: argparse.Namespace) -> int:
    """Cancel recorded remote Modal calls for a step or run."""

    def payload() -> Any:
        from artisan.errors import ArtisanError, ErrorCode
        from artisan.modal.inspect import cancel_modal_run

        storage = _storage_config(args)
        try:
            return cancel_modal_run(
                _require_delta_root(args),
                pipeline_run_id=args.run,
                step_run_id=args.step_run_id,
                confirm_cancel=True,
                terminate_containers=bool(args.terminate_containers),
                files_root=args.files_root,
                storage=storage,
                timeout_seconds=args.timeout,
            )
        except (RuntimeError, ValueError) as exc:
            raise ArtisanError(
                ErrorCode.STORE_INTEGRITY_FAILED,
                str(exc),
                error_type="config",
            ) from exc

    return _emit(args, payload)


def _env_prune(args: argparse.Namespace) -> int:
    """Remove unused prepared environments; exit with 1 if any could not be removed."""
    result: dict[str, Any] = {}

    def payload() -> Any:
        from artisan.errors import ArtisanError, ErrorCode
        from artisan.execution.environments.cache_cleanup import (
            UNUSED_AFTER,
            prune_environments,
        )
        from artisan.execution.local_software import default_cache_root

        try:
            report = prune_environments(
                args.cache_root or default_cache_root(),
                older_than=UNUSED_AFTER if args.older_than is None else args.older_than,
                dry_run=args.dry_run,
                retired=args.retired,
                docker=_installed_docker() if args.images else None,
            )
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            raise ArtisanError(
                ErrorCode.ENVIRONMENT_PRUNE_FAILED,
                str(exc),
                error_type="io",
            ) from exc
        result["report"] = report
        return report

    if args.retired:
        sys.stderr.write(
            "Warning: an older Artisan may still be using the earlier layouts, "
            "including `native`. Its running processes hold no lock that this command "
            "can see.\n"
        )
    exit_code = _emit(args, payload)
    report = result.get("report")
    if exit_code == 0 and report is not None and report.failures:
        return 1
    return exit_code


def _installed_docker() -> DockerRuntime:
    """Select the Docker client on ``PATH``."""
    from artisan.execution.environments.container_runtime import DockerRuntime

    executable = shutil.which("docker")
    if executable is None:
        msg = "--images needs the docker command, which is not on PATH"
        raise FileNotFoundError(msg)
    return DockerRuntime(Path(executable).absolute())


def _file_shaped(inputs: dict[str, Any]) -> dict[str, list[str]]:
    """Normalize wire-delivered inputs to the list shape preprocess produced.

    A bare string is a single file (the endpoint protocol's
    one-file-per-role shape, wrapped str → [str]); lists of paths pass
    through. This is what makes ``execute_function``'s view identical
    in-process, under the local command adapter, and behind the endpoint worker.

    Args:
        inputs: Parsed ``--inputs`` JSON (role → path or paths).

    Returns:
        Role → list-of-paths.

    Raises:
        ValueError: When a value is neither a path nor a list of paths.
    """
    normalized: dict[str, list[str]] = {}
    for role, value in inputs.items():
        if isinstance(value, str):
            normalized[role] = [value]
        elif isinstance(value, list) and all(isinstance(v, str) for v in value):
            normalized[role] = value
        else:
            msg = (
                f"input {role!r} is {type(value).__name__}, not a file path — "
                "run_function_as_command ops receive role -> path(s); scalars belong "
                "in Params"
            )
            raise ValueError(msg)
    return normalized


def _op_run(args: argparse.Namespace) -> int:
    """Establish command scope before importing operation code."""
    from artisan.utils.command_supervisor import (
        CommandOwnershipError,
        managed_invocation,
    )
    from artisan.utils.traceback import format_error

    try:
        with managed_invocation():
            return _op_run_managed(args)
    except CommandOwnershipError:
        sys.stderr.write("Managed command ownership could not be confirmed\n")
        return 1
    except Exception as error:
        sys.stderr.write(format_error(error) + "\n")
        return 1


def _op_run_managed(args: argparse.Namespace) -> int:
    """Run execute_function() through the command adapter.

    Resolves the class by ``module:Qualname`` (no registry discovery),
    rebuilds the op from the params JSON, and calls the Python body
    directly. The log path points at a throwaway tempfile so nothing
    pollutes output collection; logging that matters goes to
    stdout/stderr, which the parent ``run_command`` captures to the
    unit log.
    """
    from artisan.composites.base.snapshots import instantiate_parameters
    from artisan.registry.resolve import resolve_operation
    from artisan.schemas.specs.input_models import ExecuteInput
    from artisan.utils.command_supervisor import close_command_scope

    module, sep, qualname = args.target.partition(":")
    if not sep or not module or not qualname:
        sys.stderr.write(f"target {args.target!r} is not module:Qualname\n")
        return 1
    try:
        op_cls = resolve_operation(f"{module}:{qualname}")
        normalized = _file_shaped(json.loads(args.inputs))
        op = cast(
            "OperationDefinition",
            instantiate_parameters(op_cls, json.loads(args.params)),
        )
    except (ImportError, AttributeError, TypeError, ValueError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    fd, log_path = tempfile.mkstemp(prefix="artisan-op-run-", suffix=".log")
    os.close(fd)
    try:
        result = op.execute_function(
            ExecuteInput(
                execute_dir=args.execute_dir or os.getcwd(),
                inputs=normalized,
                log_path=log_path,
            )
        )
    except BaseException as error:
        if close_command_scope(error):
            Path(log_path).unlink(missing_ok=True)
        raise
    else:
        close_command_scope()
        Path(log_path).unlink(missing_ok=True)
    if result is not None:
        sys.stderr.write(
            f"{op_cls.__name__}.execute_function returned "
            f"{type(result).__name__} — run_function_as_command ops must write files "
            "to execute_dir and return None\n"
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
