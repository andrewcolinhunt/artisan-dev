"""Check tracked text files and notebooks for non-portable or leaked content."""

from __future__ import annotations

import argparse
import io
import json
import re
import subprocess
import sys
import tokenize
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

_SYNTHETIC_HOME_USERS = frozenset({"user", "example", "docker"})

_POSIX_HOME_RE = re.compile(r"(?<![A-Za-z0-9._-])/(?:home|Users)/([A-Za-z0-9._-]+)")
_WINDOWS_HOME_RE = re.compile(
    r"(?<![A-Za-z0-9_])[A-Za-z]:\\{1,2}Users\\{1,2}([A-Za-z0-9._-]+)"
)
_MODAL_MOUNT_RE = re.compile(r"/__modal" r"/volumes/")
_MODAL_ID_RE = re.compile(r"\b(?:vo|ap|im|fc|ta|fu|ws|sb)-[A-Za-z0-9]{20,}\b")
_MODAL_URL_RE = re.compile(r"\b[A-Za-z0-9][A-Za-z0-9-]*\.modal" r"\.run\b")
_LOCAL_HOST_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])[A-Za-z0-9][A-Za-z0-9-]*\.local(?![A-Za-z0-9_.-])"
)

_PY_STRING_AND_COMMENT_TOKENS = frozenset(
    {tokenize.STRING, tokenize.COMMENT, tokenize.FSTRING_MIDDLE}
)


@dataclass(frozen=True)
class HygieneViolation:
    """One repository hygiene finding at a file and 1-based line number."""

    path: str
    line: int
    rule: str
    detail: str


def _scan_line_rules(text: str, display: str) -> list[HygieneViolation]:
    violations: list[HygieneViolation] = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        for pattern in (_POSIX_HOME_RE, _WINDOWS_HOME_RE):
            for match in pattern.finditer(line):
                if match.group(1) not in _SYNTHETIC_HOME_USERS:
                    violations.append(
                        HygieneViolation(
                            display,
                            line_no,
                            "home-path",
                            f"non-synthetic host home path: {match.group(0)}",
                        )
                    )
        for match in _MODAL_MOUNT_RE.finditer(line):
            violations.append(
                HygieneViolation(
                    display,
                    line_no,
                    "modal-mount",
                    f"internal Modal volume mount path: {match.group(0)}",
                )
            )
        for match in _MODAL_ID_RE.finditer(line):
            violations.append(
                HygieneViolation(
                    display,
                    line_no,
                    "modal-id",
                    f"Modal resource identifier: {match.group(0)}",
                )
            )
        for match in _MODAL_URL_RE.finditer(line):
            violations.append(
                HygieneViolation(
                    display,
                    line_no,
                    "modal-url",
                    f"Modal endpoint URL: {match.group(0)}",
                )
            )
    return violations


def _scan_local_hostname_lines(text: str, display: str) -> list[HygieneViolation]:
    violations: list[HygieneViolation] = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        for match in _LOCAL_HOST_RE.finditer(line):
            violations.append(
                HygieneViolation(
                    display,
                    line_no,
                    "local-hostname",
                    f"local mDNS hostname: {match.group(0)}",
                )
            )
    return violations


def _scan_local_hostname_python(text: str, display: str) -> list[HygieneViolation]:
    violations: list[HygieneViolation] = []
    try:
        tokens = tokenize.generate_tokens(io.StringIO(text).readline)
        for token in tokens:
            if token.type not in _PY_STRING_AND_COMMENT_TOKENS:
                continue
            for match in _LOCAL_HOST_RE.finditer(token.string):
                line_no = token.start[0] + token.string[: match.start()].count("\n")
                violations.append(
                    HygieneViolation(
                        display,
                        line_no,
                        "local-hostname",
                        f"local mDNS hostname: {match.group(0)}",
                    )
                )
    except (tokenize.TokenError, IndentationError):
        return _scan_local_hostname_lines(text, display)
    return violations


def _scan_notebook_outputs(text: str, display: str) -> list[HygieneViolation]:
    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        return [
            HygieneViolation(
                display,
                error.lineno,
                "notebook-output",
                f"malformed notebook JSON: {error.msg}",
            )
        ]
    if not isinstance(document, dict) or not isinstance(document.get("cells"), list):
        return [
            HygieneViolation(
                display,
                1,
                "notebook-output",
                "invalid notebook structure (expected object with 'cells' list)",
            )
        ]
    violations: list[HygieneViolation] = []
    for index, cell in enumerate(document["cells"], start=1):
        if not isinstance(cell, dict):
            violations.append(
                HygieneViolation(
                    display,
                    1,
                    "notebook-output",
                    f"notebook cell {index} is not a JSON object",
                )
            )
            continue
        if cell.get("cell_type") != "code":
            continue
        if cell.get("outputs") or cell.get("execution_count") is not None:
            violations.append(
                HygieneViolation(
                    display,
                    1,
                    "notebook-output",
                    f"code cell {index} contains saved outputs or execution_count",
                )
            )
    return violations


def check_file(path: Path, display: str) -> list[HygieneViolation]:
    """Scan one text file or notebook and return all hygiene violations."""
    if path.is_symlink() or not path.is_file():
        return []
    raw = path.read_bytes()
    if b"\x00" in raw[:8192]:
        return []
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return []

    violations = _scan_line_rules(text, display)
    if ".local" in text:
        if path.suffix == ".py":
            violations.extend(_scan_local_hostname_python(text, display))
        else:
            violations.extend(_scan_local_hostname_lines(text, display))
    if path.suffix == ".ipynb":
        violations.extend(_scan_notebook_outputs(text, display))
    return sorted(violations, key=lambda item: (item.line, item.rule, item.detail))


def check_paths(root: Path, paths: Sequence[str]) -> list[HygieneViolation]:
    """Scan a sequence of repository-relative or absolute paths."""
    violations: list[HygieneViolation] = []
    for display in paths:
        candidate = Path(display)
        resolved = candidate if candidate.is_absolute() else root / candidate
        violations.extend(check_file(resolved, display))
    return violations


def _git_tracked_paths(root: Path) -> list[str]:
    result = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=root,
        capture_output=True,
        check=True,
    )
    return [entry.decode("utf-8") for entry in result.stdout.split(b"\x00") if entry]


def main(argv: Sequence[str] | None = None) -> int:
    """Run repository hygiene checks on supplied paths or all tracked files."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "paths",
        nargs="*",
        help="Files to inspect; defaults to all git-tracked files",
    )
    args = parser.parse_args(argv)
    root = Path.cwd()
    paths = list(args.paths) if args.paths else _git_tracked_paths(root)
    violations = check_paths(root, paths)
    for item in violations:
        sys.stderr.write(f"{item.path}:{item.line}: [{item.rule}] {item.detail}\n")
    return 1 if violations else 0


if __name__ == "__main__":
    raise SystemExit(main())
