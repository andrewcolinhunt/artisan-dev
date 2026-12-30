"""Built-in offline validator for Artisan and downstream skill directories."""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

from artisan.errors import ArtisanError, ErrorCode
from artisan.skills._discovery import (
    parse_skill_frontmatter,
    validate_frontmatter_fields,
)
from artisan.skills._models import SkillValidationIssue, SkillValidationReport

MAX_SKILL_MD_LINES = 500
_FENCE = re.compile(r"^\s{0,3}(`{3,}|~{3,})(.*)$")
_INLINE_CODE = re.compile(r"(`+)(?:(?!\1).)*?\1")
_MD_LINK = re.compile(r"\]\(([^)]+)\)")
_IGNORED_NAMES = frozenset({"__pycache__", ".DS_Store"})


def _extract_relative_markdown_links(text: str) -> Iterator[tuple[int, str]]:
    """Yield ``(line_number, target)`` for relative Markdown links outside code."""
    lines = text.splitlines()
    index = 0
    while index < len(lines):
        line = lines[index]
        match = _FENCE.match(line)
        if match is not None:
            fence = match.group(1)
            closing = re.compile(
                rf"^\s{{0,3}}{re.escape(fence[0])}{{{len(fence)},}}\s*$"
            )
            index += 1
            while index < len(lines) and closing.match(lines[index]) is None:
                index += 1
            index += 1
            continue

        stripped_inline = _INLINE_CODE.sub("", line)
        for raw_target in _MD_LINK.findall(stripped_inline):
            candidate = raw_target.strip()
            if not candidate:
                continue
            if candidate.startswith("<") and ">" in candidate:
                candidate = candidate[1 : candidate.index(">")].strip()
            else:
                candidate = candidate.split()[0]
            if candidate.startswith(("http://", "https://", "mailto:", "#")):
                continue
            path_part = candidate.split("#", 1)[0].strip()
            if path_part:
                yield index + 1, path_part
        index += 1


def _check_markdown_links(
    *,
    skill_name: str,
    skill_root: Path,
    markdown_path: Path,
    text: str,
    issues: list[SkillValidationIssue],
) -> None:
    resolved_root = skill_root.resolve()
    rel_file = markdown_path.relative_to(skill_root).as_posix()
    for line_number, target in _extract_relative_markdown_links(text):
        resolved = (markdown_path.parent / target).resolve()
        if not resolved.is_relative_to(resolved_root):
            issues.append(
                SkillValidationIssue(
                    skill=skill_name,
                    file=rel_file,
                    code="escaping_link",
                    message=f"Line {line_number}: relative link {target!r} escapes skill directory",
                )
            )
            continue
        if not resolved.is_file():
            issues.append(
                SkillValidationIssue(
                    skill=skill_name,
                    file=rel_file,
                    code="broken_link",
                    message=f"Line {line_number}: relative link {target!r} target does not exist",
                )
            )
            continue
        try:
            target_text = resolved.read_text(encoding="utf-8", errors="strict")
        except (OSError, UnicodeError):
            issues.append(
                SkillValidationIssue(
                    skill=skill_name,
                    file=rel_file,
                    code="invalid_link_target",
                    message=f"Line {line_number}: relative link {target!r} is not readable UTF-8",
                )
            )
            continue
        if not target_text.strip():
            issues.append(
                SkillValidationIssue(
                    skill=skill_name,
                    file=rel_file,
                    code="empty_link_target",
                    message=f"Line {line_number}: relative link {target!r} points to an empty file",
                )
            )


def _validate_one_skill(skill_dir: Path, issues: list[SkillValidationIssue]) -> None:
    skill_name = skill_dir.name
    resolved_root = skill_dir.resolve()

    # Check for symlink escapes anywhere under the skill directory.
    for entry in sorted(skill_dir.rglob("*")):
        if entry.name in _IGNORED_NAMES:
            continue
        if entry.is_symlink() and not entry.resolve().is_relative_to(resolved_root):
            issues.append(
                SkillValidationIssue(
                    skill=skill_name,
                    file=entry.relative_to(skill_dir).as_posix(),
                    code="symlink_escape",
                    message="Symlink target escapes the skill directory",
                )
            )

    skill_md = skill_dir / "SKILL.md"
    if not skill_md.is_file():
        issues.append(
            SkillValidationIssue(
                skill=skill_name,
                file="SKILL.md",
                code="missing_skill_md",
                message="Skill directory is missing SKILL.md",
            )
        )
        return

    try:
        text_skill_md = skill_md.read_bytes().decode("utf-8", errors="strict")
    except (OSError, UnicodeError) as exc:
        issues.append(
            SkillValidationIssue(
                skill=skill_name,
                file="SKILL.md",
                code="invalid_utf8",
                message=f"SKILL.md must be valid UTF-8: {exc}",
            )
        )
        return

    if not text_skill_md.strip():
        issues.append(
            SkillValidationIssue(
                skill=skill_name,
                file="SKILL.md",
                code="empty_file",
                message="SKILL.md must not be empty",
            )
        )
        return

    line_count = len(text_skill_md.splitlines())
    if line_count > MAX_SKILL_MD_LINES:
        issues.append(
            SkillValidationIssue(
                skill=skill_name,
                file="SKILL.md",
                code="skill_md_too_long",
                message=f"SKILL.md has {line_count} lines (maximum is {MAX_SKILL_MD_LINES})",
            )
        )

    try:
        frontmatter, _ = parse_skill_frontmatter(text_skill_md)
        validate_frontmatter_fields(frontmatter, skill_name)
    except ValueError as exc:
        issues.append(
            SkillValidationIssue(
                skill=skill_name,
                file="SKILL.md",
                code="invalid_frontmatter",
                message=str(exc),
            )
        )

    _check_markdown_links(
        skill_name=skill_name,
        skill_root=skill_dir,
        markdown_path=skill_md,
        text=text_skill_md,
        issues=issues,
    )

    references_dir = skill_dir / "references"
    if not references_dir.exists():
        return
    if not references_dir.is_dir():
        issues.append(
            SkillValidationIssue(
                skill=skill_name,
                file="references",
                code="invalid_references_dir",
                message="'references' must be a directory",
            )
        )
        return

    for child in sorted(references_dir.iterdir(), key=lambda p: p.name):
        if child.name in _IGNORED_NAMES:
            continue
        rel = child.relative_to(skill_dir).as_posix()
        if child.is_dir():
            issues.append(
                SkillValidationIssue(
                    skill=skill_name,
                    file=rel,
                    code="nested_references_dir",
                    message="references/ must be at most one level deep (no subdirectories)",
                )
            )
            continue
        if not child.is_file() or child.suffix != ".md":
            continue

        try:
            text_ref = child.read_bytes().decode("utf-8", errors="strict")
        except (OSError, UnicodeError) as exc:
            issues.append(
                SkillValidationIssue(
                    skill=skill_name,
                    file=rel,
                    code="invalid_utf8",
                    message=f"Reference file must be valid UTF-8: {exc}",
                )
            )
            continue

        if not text_ref.strip():
            issues.append(
                SkillValidationIssue(
                    skill=skill_name,
                    file=rel,
                    code="empty_file",
                    message="Reference file must not be empty",
                )
            )
            continue

        _check_markdown_links(
            skill_name=skill_name,
            skill_root=skill_dir,
            markdown_path=child,
            text=text_ref,
            issues=issues,
        )


def validate_skills(path: str | Path) -> SkillValidationReport:
    """Validate a single skill directory or a root directory containing skills.

    Args:
        path: Path to either one skill folder (containing ``SKILL.md``) or a
            parent directory containing skill subdirectories.

    Returns:
        Structured ``SkillValidationReport`` listing all checked skills and issues.

    Raises:
        ArtisanError: The supplied path does not exist or is not a directory.
    """
    target = Path(path)
    if not target.exists() or not target.is_dir():
        raise ArtisanError(
            ErrorCode.SKILL_SYNC_FAILED,
            f"Skill validation path is not an existing directory: {target}",
            error_type="validation",
            field="path",
            hint="Pass a skill directory containing SKILL.md or a parent skills/ directory.",
            recovery_hint="CHECK_INPUT",
        )

    issues: list[SkillValidationIssue] = []
    if (target / "SKILL.md").is_file():
        skill_dirs = [target]
    else:
        skill_dirs = sorted(
            (
                child
                for child in target.iterdir()
                if child.is_dir()
                and not child.name.startswith(".")
                and child.name not in _IGNORED_NAMES
            ),
            key=lambda p: p.name,
        )
        if not skill_dirs:
            issues.append(
                SkillValidationIssue(
                    skill=target.name,
                    file=".",
                    code="no_skills_found",
                    message="Directory contains no skill subdirectories",
                )
            )

    checked: list[str] = []
    for skill_dir in skill_dirs:
        checked.append(skill_dir.name)
        _validate_one_skill(skill_dir, issues)

    return SkillValidationReport(
        valid=len(issues) == 0,
        path=str(target),
        checked_skills=tuple(checked),
        issues=tuple(issues),
    )
