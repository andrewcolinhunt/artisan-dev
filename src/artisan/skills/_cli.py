"""CLI handlers for ``artisan skills`` commands."""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING, Any

from artisan._cli_output import _diagnostics_to_stderr

if TYPE_CHECKING:
    import argparse

    from artisan.skills._models import (
        SkillListResult,
        SkillSyncReport,
        SkillTopicContent,
        SkillValidationReport,
    )


def run_skills_command(args: argparse.Namespace) -> int:
    """Execute one ``artisan skills`` subcommand and format output."""
    from artisan.errors import ArtisanError

    error: ArtisanError | None = None
    exit_code = 0
    result: Any = None
    with _diagnostics_to_stderr():
        try:
            exit_code, result = _dispatch(args)
        except ArtisanError as exc:
            error = exc

    if error is not None:
        if args.json:
            sys.stdout.write(json.dumps(error.to_dict()) + "\n")
        else:
            sys.stderr.write(f"{error}\n")
        return 1

    if args.json:
        sys.stdout.write(json.dumps(result.model_dump(mode="json")) + "\n")
        return exit_code

    rendered = _render_human(args.skills_command, result)
    if exit_code and args.skills_command in {"sync", "validate"}:
        sys.stderr.write(rendered)
    else:
        sys.stdout.write(rendered)
    return exit_code


def _dispatch(args: argparse.Namespace) -> tuple[int, Any]:
    command = args.skills_command
    if command == "list":
        from artisan.skills._sync import list_skills_with_status

        return 0, list_skills_with_status(target_dir=args.target_dir)

    if command == "show":
        from artisan.skills._discovery import read_skill_topic

        return 0, read_skill_topic(
            args.name,
            args.topic,
            default_to_overview=True,
        )

    if command == "sync":
        from artisan.skills._sync import DEFAULT_TARGET_DIR, sync_skills

        report = sync_skills(
            target_dir=args.target_dir or DEFAULT_TARGET_DIR,
            claude=args.claude,
            windsurf=args.windsurf,
            all_agents=args.all_agents,
            copy=args.copy,
            check=args.check,
            force=args.force,
        )
        return (0 if report.in_sync else 1), report

    from artisan.skills._validate import validate_skills

    validation = validate_skills(args.path)
    return (0 if validation.valid else 1), validation


def _render_human(command: str, result: Any) -> str:
    if command == "list":
        return _render_list(result)
    if command == "show":
        return _render_show(result)
    if command == "sync":
        return _render_sync(result)
    return _render_validate(result)


def _render_list(result: SkillListResult) -> str:
    if not result.skills:
        return "(no skills discovered)\n"
    lines: list[str] = []
    for skill in result.skills:
        state = f" [{skill.sync_state}]" if skill.sync_state is not None else ""
        topics = ",".join(topic.topic for topic in skill.topics)
        lines.append(
            f"{skill.name:<24} {skill.distribution}=={skill.package_version} "
            f"({skill.origin}){state}  topics: {topics}"
        )
    return "\n".join(lines) + "\n"


def _render_show(result: SkillTopicContent) -> str:
    header = (
        f"{result.distribution} {result.package_version} | "
        f"{result.name}:{result.topic} | {result.origin} | "
        f"{result.digest_algorithm}:{result.content_digest}\n\n"
    )
    suffix = "" if result.markdown.endswith("\n") else "\n"
    return header + result.markdown + suffix


def _render_sync(report: SkillSyncReport) -> str:
    mode_label = "check" if report.check_only else "sync"
    proj_label = ",".join(report.projections) if report.projections else "none"
    lines = [
        f"skills {mode_label}: target={report.target_dir} "
        f"projections={proj_label} ({report.projection_mode}) "
        f"in_sync={report.in_sync}"
    ]
    for entry in report.entries:
        detail = f" — {entry.detail}" if entry.detail else ""
        lines.append(f"  {entry.status:<18} {entry.name}{detail}")
    return "\n".join(lines) + "\n"


def _render_validate(report: SkillValidationReport) -> str:
    if report.valid:
        names = ", ".join(report.checked_skills)
        return f"OK: validated {len(report.checked_skills)} skill(s): {names}\n"
    lines = [
        f"FAILED: {len(report.issues)} issue(s) across "
        f"{len(report.checked_skills)} skill(s) in {report.path}"
    ]
    for issue in report.issues:
        lines.append(f"  [{issue.code}] {issue.skill}/{issue.file}: {issue.message}")
    return "\n".join(lines) + "\n"
