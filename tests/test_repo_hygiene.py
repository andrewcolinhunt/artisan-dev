"""Repository hygiene scanner catches leaked paths, IDs, hostnames, and notebook outputs."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.check_repo_hygiene import check_file, check_paths, main


def test_home_path_rule_catches_real_homes_and_allows_synthetic_or_url_subpaths(
    tmp_path: Path,
) -> None:
    sample = tmp_path / "doc.md"
    lines = [
        "ok posix: /" + "home/user/work",
        "ok example: /" + "home/example/work",
        "ok docker: /" + "home/docker/work",
        "ok placeholder: /" + "home/<user>/work",
        "ok url subpath: https://example.com/" + "home/docs",
        "ok win example: C:\\" + "Users\\example\\work",
        "bad posix home: /" + "home/alice/project",
        "bad macos users: /" + "Users/bob/project",
        "bad win single slash: C:\\" + "Users\\charlie\\project",
        "bad win double slash: D:\\\\" + "Users\\\\dana\\\\project",
    ]
    sample.write_text("\n".join(lines) + "\n", encoding="utf-8")

    violations = check_file(sample, "doc.md")
    assert [(v.line, v.rule) for v in violations] == [
        (7, "home-path"),
        (8, "home-path"),
        (9, "home-path"),
        (10, "home-path"),
    ]


def test_modal_mount_id_and_url_rules(tmp_path: Path) -> None:
    sample = tmp_path / "modal.txt"
    long_id = "vo-" + "A" * 22
    ulid_id = "ta-" + "01J" + "B" * 23
    short_test_id = "ap-ExactReturned123"
    lines = [
        f"ok synthetic id: {short_test_id}",
        "ok placeholder url: <app>." + "modal.run",
        "bad mount: /" + "__modal" + "/volumes/" + long_id,
        f"bad ulid: {ulid_id}",
        "bad url: https://demo--app." + "modal.run/health",
    ]
    sample.write_text("\n".join(lines) + "\n", encoding="utf-8")

    violations = check_file(sample, "modal.txt")
    assert [(v.line, v.rule) for v in violations] == [
        (3, "modal-id"),
        (3, "modal-mount"),
        (4, "modal-id"),
        (5, "modal-url"),
    ]


def test_local_hostname_rule_on_non_python_files(tmp_path: Path) -> None:
    sample = tmp_path / "notes.md"
    lines = [
        "ok dotted module: artisan.execution.compute." + "local",
        "ok hyphenated domain: artisan." + "local-software-v1",
        "ok local markdown file: CLAUDE." + "local.md",
        "bad mdns host: ssh " + "workstation." + "local",
        "bad hyphenated host: https://" + "ridge-mbp." + "local:8443/api",
    ]
    sample.write_text("\n".join(lines) + "\n", encoding="utf-8")

    violations = check_file(sample, "notes.md")
    assert [(v.line, v.rule) for v in violations] == [
        (4, "local-hostname"),
        (5, "local-hostname"),
    ]


def test_local_hostname_rule_on_python_ignores_attributes_and_catches_literals(
    tmp_path: Path,
) -> None:
    clean_attr = "self." + "local"
    host_one = "workstation." + "local"
    host_two = "ridge-mbp." + "local"
    host_three = "cluster-01." + "local"
    host_four = "multiline-host." + "local"

    valid_py = tmp_path / "module.py"
    valid_py.write_text(
        "\n".join(
            [
                f"value = {clean_attr}",
                "other = custom." + "local",
                f'string_host = "{host_one}"',
                f"fstring_host = f'https://{host_two}/{{value}}'",
                f"# comment mentioning {host_three}",
                'doc = """',
                "first line",
                f"line with {host_four}",
                '"""',
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    violations = check_file(valid_py, "module.py")
    assert [(v.line, v.rule) for v in violations] == [
        (3, "local-hostname"),
        (4, "local-hostname"),
        (5, "local-hostname"),
        (8, "local-hostname"),
    ]

    # Malformed Python syntax falls back to line scanning without crashing.
    broken_py = tmp_path / "broken.py"
    broken_py.write_text(f'unterminated = "{host_one}\n', encoding="utf-8")
    broken_violations = check_file(broken_py, "broken.py")
    assert [(v.line, v.rule) for v in broken_violations] == [(1, "local-hostname")]


def test_notebook_output_rule_catches_outputs_execution_count_and_malformed_json(
    tmp_path: Path,
) -> None:
    clean_nb = tmp_path / "clean.ipynb"
    clean_nb.write_text(
        json.dumps(
            {
                "cells": [
                    {"cell_type": "markdown", "source": ["# Title"]},
                    {
                        "cell_type": "code",
                        "execution_count": None,
                        "outputs": [],
                        "source": ["x = 1"],
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    assert check_file(clean_nb, "clean.ipynb") == []

    dirty_nb = tmp_path / "dirty.ipynb"
    dirty_nb.write_text(
        json.dumps(
            {
                "cells": [
                    {
                        "cell_type": "code",
                        "execution_count": 1,
                        "outputs": [],
                        "source": ["x = 1"],
                    },
                    {
                        "cell_type": "code",
                        "execution_count": None,
                        "outputs": [{"output_type": "stream", "text": ["hi\n"]}],
                        "source": ["print('hi')"],
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    dirty_violations = check_file(dirty_nb, "dirty.ipynb")
    assert len(dirty_violations) == 2
    assert all(v.rule == "notebook-output" for v in dirty_violations)

    bad_json_nb = tmp_path / "bad.ipynb"
    bad_json_nb.write_text("{not valid json", encoding="utf-8")
    bad_json_violations = check_file(bad_json_nb, "bad.ipynb")
    assert [v.rule for v in bad_json_violations] == ["notebook-output"]

    bad_shape_nb = tmp_path / "bad_shape.ipynb"
    bad_shape_nb.write_text('{"cells": "not-a-list"}', encoding="utf-8")
    assert [v.rule for v in check_file(bad_shape_nb, "bad_shape.ipynb")] == [
        "notebook-output"
    ]


def test_skips_symlinks_and_binary_files_and_cli_exit_codes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    binary = tmp_path / "blob.bin"
    binary.write_bytes(b"\x00/" + b"home/alice/secret")
    assert check_file(binary, "blob.bin") == []

    target = tmp_path / "target.txt"
    target.write_text("/" + "home/alice/secret\n", encoding="utf-8")
    link = tmp_path / "link.txt"
    link.symlink_to(target)
    assert check_file(link, "link.txt") == []

    assert main([str(binary)]) == 0
    assert capsys.readouterr().err == ""

    assert main([str(target)]) == 1
    assert "[home-path]" in capsys.readouterr().err


def test_scanner_passes_on_itself() -> None:
    repo_root = Path(__file__).parents[1]
    script = repo_root / "scripts" / "check_repo_hygiene.py"
    assert check_file(script, "scripts/check_repo_hygiene.py") == []


def test_tracked_checkout_is_hygiene_clean() -> None:
    repo_root = Path(__file__).parents[1]
    if not (repo_root / ".git").exists() or shutil.which("git") is None:
        pytest.skip("requires a git checkout")
    result = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=repo_root,
        capture_output=True,
        check=True,
    )
    tracked = [entry.decode("utf-8") for entry in result.stdout.split(b"\x00") if entry]
    violations = check_paths(repo_root, tracked)
    assert violations == [], "\n".join(
        f"{v.path}:{v.line}: [{v.rule}] {v.detail}" for v in violations
    )


def test_cli_script_invocation_succeeds_on_clean_file(tmp_path: Path) -> None:
    repo_root = Path(__file__).parents[1]
    script = repo_root / "scripts" / "check_repo_hygiene.py"
    clean = tmp_path / "clean.txt"
    clean.write_text("ordinary portable text\n", encoding="utf-8")
    result = subprocess.run(
        [sys.executable, str(script), str(clean)],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    assert result.stderr == ""
