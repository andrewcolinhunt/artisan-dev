"""Tests for skill discovery, entry points, syncing, and validation."""

from __future__ import annotations

import importlib.metadata
import json
import os
import subprocess
import sys
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from artisan.cli import main
from artisan.errors import ArtisanError, ErrorCode
from artisan.skills import (
    SKILL_ENTRY_POINT_GROUP,
    SkillProviderRoot,
    discover_skills,
    read_skill_topic,
    resolve_package_skills_root,
    sync_skills,
    validate_skills,
)
from artisan.skills import _discovery as discovery_mod

_REPO_ROOT = Path(__file__).resolve().parents[3]


def _write_skill_dir(
    root: Path,
    name: str,
    *,
    description: str = "Example skill description.",
    body: str = "# Example Skill\n\nBody text.\n",
    references: dict[str, str] | None = None,
    frontmatter_name: str | None = None,
) -> Path:
    skill_dir = root / name
    skill_dir.mkdir(parents=True, exist_ok=True)
    fm_name = name if frontmatter_name is None else frontmatter_name
    skill_md = f"---\nname: {fm_name}\ndescription: {description}\n---\n\n{body}"
    (skill_dir / "SKILL.md").write_text(skill_md, encoding="utf-8")
    if references:
        ref_dir = skill_dir / "references"
        ref_dir.mkdir(exist_ok=True)
        for filename, content in references.items():
            ref_path = ref_dir / filename
            ref_path.parent.mkdir(parents=True, exist_ok=True)
            ref_path.write_text(content, encoding="utf-8")
    return skill_dir


@dataclass(frozen=True)
class _FakeDist:
    name: str
    version: str


class _FakeEntryPoint:
    def __init__(
        self,
        name: str,
        factory: Any,
        *,
        dist_name: str,
        version: str = "1.2.3",
        value: str = "fake_pkg._skills:get_skills_root",
    ) -> None:
        self.name = name
        self.value = value
        self.group = SKILL_ENTRY_POINT_GROUP
        self.dist = _FakeDist(name=dist_name, version=version)
        self._factory = factory

    def load(self) -> Any:
        return self._factory


def test_discover_builtin_artisan_skills() -> None:
    skills = discover_skills()
    names = [skill.name for skill in skills]
    assert names == [
        "artifact-write",
        "composite-write",
        "operation-write",
        "pipeline-operate",
        "pipeline-write",
    ]
    for skill in skills:
        assert skill.distribution == "dexterity-artisan"
        assert skill.origin in {"package", "source_checkout"}
        assert len(skill.content_digest) == 32
        assert "SKILL.md" in skill.files


def test_resolve_package_skills_root_packaged_and_archive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pkg_dir = tmp_path / "pkg"
    _write_skill_dir(pkg_dir / "_skills", "demo-skill")
    monkeypatch.setattr(importlib.resources, "files", lambda _: pkg_dir)

    resolved = resolve_package_skills_root("fake_pkg", dist_name="fake-pkg")
    assert resolved.origin == "package"
    assert resolved.root == pkg_dir / "_skills"

    # Archive-backed Traversable also works cleanly.
    archive = tmp_path / "pkg.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr(
            "fake_pkg/_skills/demo-skill/SKILL.md",
            "---\nname: demo-skill\ndescription: Demo.\n---\n# Demo\n",
        )
    with zipfile.ZipFile(archive) as zf:
        zip_pkg = zipfile.Path(zf, at="fake_pkg/")
        monkeypatch.setattr(importlib.resources, "files", lambda _: zip_pkg)
        archived = resolve_package_skills_root("fake_pkg", dist_name="fake-pkg")
        assert archived.origin == "package"
        assert archived.root.joinpath("demo-skill", "SKILL.md").is_file()


def test_resolve_package_skills_root_invalid_bundle_never_falls_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pkg_dir = tmp_path / "pkg"
    pkg_dir.mkdir()
    (pkg_dir / "_skills").write_text("not a dir", encoding="utf-8")
    monkeypatch.setattr(importlib.resources, "files", lambda _: pkg_dir)

    with pytest.raises(ArtisanError) as caught:
        resolve_package_skills_root("fake_pkg", dist_name="fake-pkg")
    assert caught.value.code == ErrorCode.SKILL_UNAVAILABLE


def test_entry_point_discovery_and_skill_topics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    downstream_root = tmp_path / "downstream_skills"
    _write_skill_dir(
        downstream_root,
        "domain-pipeline",
        description="Domain-specific pipeline authoring.",
        body="# Domain Pipeline\n\nSee [details](references/details.md).\n",
        references={"details.md": "# Domain Details\n\nExact contract.\n"},
    )
    ep = _FakeEntryPoint(
        "domain-pkg",
        lambda: SkillProviderRoot(root=downstream_root, origin="package"),
        dist_name="domain-pkg",
        version="0.9.0",
    )
    monkeypatch.setattr(
        importlib.metadata,
        "entry_points",
        lambda *, group: [ep] if group == SKILL_ENTRY_POINT_GROUP else [],
    )

    skills = {skill.name: skill for skill in discover_skills()}
    assert "domain-pipeline" in skills
    domain = skills["domain-pipeline"]
    assert domain.distribution == "domain-pkg"
    assert domain.package_version == "0.9.0"
    assert domain.origin == "package"
    assert domain.default_topic == "overview"
    assert [topic.topic for topic in domain.topics] == ["details", "overview"]

    # read_skill_topic reads both built-in and downstream topics.
    domain_overview = read_skill_topic("domain-pipeline")
    assert domain_overview.topic == "overview"
    assert domain_overview.resource == "SKILL.md"
    assert domain_overview.distribution == "domain-pkg"
    assert domain_overview.package_version == "0.9.0"
    assert "# Domain Pipeline" in domain_overview.markdown

    domain_details = read_skill_topic("domain-pipeline", "details")
    assert domain_details.resource == "references/details.md"
    assert "# Domain Details" in domain_details.markdown

    # Default topic for built-in skills is SKILL.md ("overview").
    skill_overview = read_skill_topic("pipeline-operate")
    assert skill_overview.topic == "overview"
    assert skill_overview.resource == "SKILL.md"

    with pytest.raises(ArtisanError) as caught:
        read_skill_topic("domain-pipeline", "nonexistent-topic")
    assert caught.value.code == ErrorCode.UNKNOWN_SKILL_TOPIC


def test_entry_point_accepts_plain_path_and_detects_collision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root_a = tmp_path / "pkg_a"
    root_b = tmp_path / "pkg_b"
    _write_skill_dir(root_a, "shared-skill")
    _write_skill_dir(root_b, "shared-skill")

    # Plain Path return works when unique.
    ep_a = _FakeEntryPoint("pkg-a", lambda: root_a, dist_name="pkg-a", version="1.0.0")
    monkeypatch.setattr(
        importlib.metadata,
        "entry_points",
        lambda *, group: [ep_a] if group == SKILL_ENTRY_POINT_GROUP else [],
    )
    assert "shared-skill" in {skill.name for skill in discover_skills()}

    # Duplicate across packages raises SKILL_NAME_COLLISION naming both dists.
    ep_b = _FakeEntryPoint("pkg-b", lambda: root_b, dist_name="pkg-b", version="2.0.0")
    monkeypatch.setattr(
        importlib.metadata,
        "entry_points",
        lambda *, group: [ep_a, ep_b] if group == SKILL_ENTRY_POINT_GROUP else [],
    )
    with pytest.raises(ArtisanError) as caught:
        discover_skills()
    assert caught.value.code == ErrorCode.SKILL_NAME_COLLISION
    assert "pkg-a" in str(caught.value)
    assert "pkg-b" in str(caught.value)


def test_builtin_artisan_provider_uses_artisan_skills_package(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pkg_dir = tmp_path / "artisan_skills_pkg"
    _write_skill_dir(pkg_dir / "_skills", "demo-skill")
    seen_packages: list[str] = []

    def _fake_files(package: str) -> Path:
        seen_packages.append(package)
        return pkg_dir

    monkeypatch.setattr(importlib.resources, "files", _fake_files)
    distribution, _, provider_root = discovery_mod._builtin_artisan_provider()
    assert distribution == "dexterity-artisan"
    assert seen_packages == ["artisan.skills"]
    assert provider_root.origin == "package"
    assert provider_root.root == pkg_dir / "_skills"


def test_skills_discovery_avoids_heavy_imports(tmp_path: Path) -> None:
    script = f"""
import sys
from pathlib import Path
from artisan.skills import discover_skills, validate_skills
skills = discover_skills()
assert len(skills) >= 5
assert validate_skills(Path({str(_REPO_ROOT / "skills")!r})).valid is True
blocked = ('artisan.storage', 'artisan.orchestration',
           'artisan.registry', 'polars', 'deltalake', 'modal')
loaded = [m for m in sys.modules if any(m == b or m.startswith(b + '.') for b in blocked)]
assert not loaded, f'Unexpected heavy imports: {{loaded}}'
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_sync_default_only_writes_agents_dir_and_manifest_is_portable(
    tmp_path: Path,
) -> None:
    target_dir = tmp_path / ".agents" / "skills"
    report = sync_skills(target_dir=target_dir)
    assert report.in_sync is True
    assert report.projections == ()
    assert report.projection_mode == "symlink"
    assert not (tmp_path / ".claude").exists()
    assert not (tmp_path / ".windsurf").exists()

    manifest_path = target_dir / ".artisan-skills.json"
    raw_manifest = manifest_path.read_text(encoding="utf-8")
    assert str(tmp_path) not in raw_manifest
    assert str(_REPO_ROOT) not in raw_manifest
    manifest = json.loads(raw_manifest)
    assert manifest["format_version"] == 1
    assert manifest["projections"] == []
    assert sorted(manifest["skills"]) == [
        "artifact-write",
        "composite-write",
        "operation-write",
        "pipeline-operate",
        "pipeline-write",
    ]
    for skill_name in manifest["skills"]:
        copied_dir = target_dir / skill_name
        assert copied_dir.is_dir()
        assert not copied_dir.is_symlink()
        assert (copied_dir / "SKILL.md").is_file()

    # Check passes cleanly with zero writes.
    check_report = sync_skills(target_dir=target_dir, check=True)
    assert check_report.in_sync is True
    assert not check_report.missing
    assert not check_report.outdated


def test_sync_sticky_projections_copy_mode_and_opt_out(tmp_path: Path) -> None:
    target_dir = tmp_path / ".agents" / "skills"
    claude_dir = tmp_path / ".claude" / "skills"
    windsurf_dir = tmp_path / ".windsurf" / "skills"

    # Unmanaged local skill inside .claude/skills must never be deleted.
    unmanaged_claude = claude_dir / "my-local-claude-skill"
    unmanaged_claude.mkdir(parents=True)
    (unmanaged_claude / "SKILL.md").write_text("# Local\n", encoding="utf-8")

    # Opt in to --claude (relative symlinks).
    report = sync_skills(target_dir=target_dir, claude=True)
    assert report.in_sync is True
    assert report.projections == ("claude",)
    assert report.projection_mode == "symlink"
    link = claude_dir / "pipeline-write"
    assert link.is_symlink()
    assert os.readlink(link) == "../../.agents/skills/pipeline-write"
    assert (link / "SKILL.md").is_file()

    # Subsequent plain sync and --check preserve sticky --claude automatically.
    plain_again = sync_skills(target_dir=target_dir)
    assert plain_again.projections == ("claude",)
    assert sync_skills(target_dir=target_dir, check=True).in_sync is True

    # Breaking a symlink is detected by --check without modifying disk.
    link.unlink()
    broken = sync_skills(target_dir=target_dir, check=True)
    assert broken.in_sync is False
    assert "pipeline-write" in broken.broken_projection
    assert not link.exists()

    # Switching to --all-agents --copy writes real copies to both projections.
    copied = sync_skills(target_dir=target_dir, all_agents=True, copy=True)
    assert copied.in_sync is True
    assert copied.projections == ("claude", "windsurf")
    assert copied.projection_mode == "copy"
    assert (claude_dir / "pipeline-write").is_dir()
    assert not (claude_dir / "pipeline-write").is_symlink()
    assert (windsurf_dir / "pipeline-write").is_dir()
    assert not (windsurf_dir / "pipeline-write").is_symlink()

    # --no-claude removes managed claude entries, leaves unmanaged intact, keeps windsurf.
    removed = sync_skills(target_dir=target_dir, claude=False)
    assert removed.in_sync is True
    assert removed.projections == ("windsurf",)
    assert not (claude_dir / "pipeline-write").exists()
    assert (unmanaged_claude / "SKILL.md").is_file()
    assert (windsurf_dir / "pipeline-write" / "SKILL.md").is_file()


def test_sync_reports_updated_when_projections_change_and_synced_when_unchanged(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    target_dir = tmp_path / ".agents" / "skills"

    initial = sync_skills(target_dir=target_dir)
    assert all(entry.status == "created" for entry in initial.entries)

    repeat = sync_skills(target_dir=target_dir)
    assert all(entry.status == "synced" for entry in repeat.entries)

    # Materializing a new projection while canonical files are unchanged reports updated.
    added_proj = sync_skills(target_dir=target_dir, claude=True, copy=True)
    assert added_proj.in_sync is True
    assert all(entry.status == "updated" for entry in added_proj.entries)

    # Repeating with the same projection reports synced.
    steady = sync_skills(target_dir=target_dir, claude=True, copy=True)
    assert all(entry.status == "synced" for entry in steady.entries)

    # Switching projection mode from copy to symlink reports updated.
    switched = sync_skills(target_dir=target_dir, claude=True, copy=False)
    assert all(entry.status == "updated" for entry in switched.entries)

    # Disabling a projection reports updated, then synced on repeat.
    disabled = sync_skills(target_dir=target_dir, claude=False)
    assert all(entry.status == "updated" for entry in disabled.entries)
    after_disable = sync_skills(target_dir=target_dir)
    assert all(entry.status == "synced" for entry in after_disable.entries)

    # --target-dir help text clarifies workspace-root anchoring for projections.
    with pytest.raises(SystemExit) as caught:
        main(["skills", "sync", "--help"])
    assert caught.value.code == 0
    help_text = capsys.readouterr().out
    assert "workspace root" in help_text
    assert "--target-dir" in help_text
    assert "not cwd" in help_text


def test_sync_preserves_unmanaged_local_skills_prunes_stale_and_detects_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target_dir = tmp_path / ".agents" / "skills"

    # Create both a unique workspace-local skill and a colliding local override.
    unique_local = target_dir / "experiment-notes"
    unique_local.mkdir(parents=True)
    (unique_local / "SKILL.md").write_text("# Local experiment\n", encoding="utf-8")

    override_local = target_dir / "pipeline-write"
    override_local.mkdir(parents=True)
    (override_local / "SKILL.md").write_text("# Custom override\n", encoding="utf-8")

    # Initial sync preserves both unmanaged directories; --check passes.
    synced = sync_skills(target_dir=target_dir)
    assert synced.in_sync is True
    assert synced.local_override == ("pipeline-write",)
    assert (unique_local / "SKILL.md").read_text() == "# Local experiment\n"
    assert (override_local / "SKILL.md").read_text() == "# Custom override\n"
    assert sync_skills(target_dir=target_dir, check=True).in_sync is True

    # Editing a managed file is detected as outdated by --check.
    managed_file = target_dir / "artifact-write" / "SKILL.md"
    managed_file.write_text("# Tampered\n", encoding="utf-8")
    drifted = sync_skills(target_dir=target_dir, check=True)
    assert drifted.in_sync is False
    assert "artifact-write" in drifted.outdated

    # --force adopts the colliding local override while preserving unique_local.
    forced = sync_skills(target_dir=target_dir, force=True)
    assert forced.in_sync is True
    assert forced.local_override == ()
    assert (unique_local / "SKILL.md").read_text() == "# Local experiment\n"
    assert "Write an Artisan Pipeline" in (override_local / "SKILL.md").read_text()

    # Simulate a downstream skill added then removed: prune removes managed copy only.
    extra_root = tmp_path / "extra_pkg"
    _write_skill_dir(extra_root, "ephemeral-skill")
    ep = _FakeEntryPoint(
        "extra-pkg",
        lambda: SkillProviderRoot(root=extra_root, origin="package"),
        dist_name="extra-pkg",
    )
    monkeypatch.setattr(
        importlib.metadata,
        "entry_points",
        lambda *, group: [ep] if group == SKILL_ENTRY_POINT_GROUP else [],
    )
    assert sync_skills(target_dir=target_dir, claude=True).in_sync is True
    assert (target_dir / "ephemeral-skill" / "SKILL.md").is_file()
    assert (tmp_path / ".claude" / "skills" / "ephemeral-skill").is_symlink()

    # Uninstall extra-pkg -> --check reports extra_managed; sync prunes it.
    monkeypatch.setattr(importlib.metadata, "entry_points", lambda *, group: [])
    extra_check = sync_skills(target_dir=target_dir, check=True)
    assert extra_check.in_sync is False
    assert extra_check.extra_managed == ("ephemeral-skill",)

    pruned = sync_skills(target_dir=target_dir)
    assert pruned.in_sync is True
    assert not (target_dir / "ephemeral-skill").exists()
    assert not (tmp_path / ".claude" / "skills" / "ephemeral-skill").exists()
    assert (unique_local / "SKILL.md").is_file()


def test_validate_skills_passes_builtin_and_catches_all_violations(
    tmp_path: Path,
) -> None:
    builtin = validate_skills(_REPO_ROOT / "skills")
    assert builtin.valid is True
    assert builtin.issues == ()
    assert len(builtin.checked_skills) == 5

    # Single skill directory mode works too.
    single = validate_skills(_REPO_ROOT / "skills" / "pipeline-write")
    assert single.valid is True
    assert single.checked_skills == ("pipeline-write",)

    # Links inside fenced code blocks and inline backticks are ignored.
    clean_root = tmp_path / "clean"
    _write_skill_dir(
        clean_root,
        "code-example",
        body=(
            "# Code Example\n\n"
            "Inline `[ignored](../../outside.md)` and valid [ref](references/doc.md).\n\n"
            "```markdown\n[also-ignored](../../outside.md)\n```\n"
        ),
        references={"doc.md": "# Doc\n\nValid.\n"},
    )
    assert validate_skills(clean_root).valid is True

    # Large reference files (>48 KiB) pass without an RPC JSON guide budget check.
    (clean_root / "code-example" / "references" / "large.md").write_text(
        "# Large\n" + ("x" * 60_000), encoding="utf-8"
    )
    assert validate_skills(clean_root).valid is True

    # Violations: bad name, escaping link, broken link, nested ref, >500 lines.
    bad_root = tmp_path / "bad"
    _write_skill_dir(
        bad_root,
        "broken-skill",
        frontmatter_name="wrong-name",
        body=(
            "# Broken\n"
            + "\n".join(f"line {i}" for i in range(510))
            + "\nSee [escape](../../outside.md) and [missing](references/missing.md).\n"
        ),
        references={"sub/nested.md": "# Nested\n"},
    )
    report = validate_skills(bad_root)
    assert report.valid is False
    codes = {issue.code for issue in report.issues}
    assert {
        "invalid_frontmatter",
        "skill_md_too_long",
        "escaping_link",
        "broken_link",
        "nested_references_dir",
    }.issubset(codes)
    assert "exceeds_guide_budget" not in codes


def test_cli_skills_end_to_end(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    target = tmp_path / ".agents" / "skills"

    # skills validate
    assert main(["skills", "validate", str(_REPO_ROOT / "skills"), "--json"]) == 0
    val_payload = json.loads(capfd.readouterr().out)
    assert val_payload["valid"] is True

    # skills sync --check fails before initial sync
    assert (
        main(["skills", "sync", "--target-dir", str(target), "--check", "--json"]) == 1
    )
    before_payload = json.loads(capfd.readouterr().out)
    assert before_payload["in_sync"] is False
    assert len(before_payload["missing"]) == 5

    # skills sync --claude succeeds, then --check passes
    assert (
        main(["skills", "sync", "--target-dir", str(target), "--claude", "--json"]) == 0
    )
    sync_payload = json.loads(capfd.readouterr().out)
    assert sync_payload["in_sync"] is True
    assert sync_payload["projections"] == ["claude"]

    assert (
        main(["skills", "sync", "--target-dir", str(target), "--check", "--json"]) == 0
    )
    assert json.loads(capfd.readouterr().out)["in_sync"] is True

    # skills list reflects synced status
    assert main(["skills", "list", "--target-dir", str(target), "--json"]) == 0
    list_payload = json.loads(capfd.readouterr().out)
    assert all(item["sync_state"] == "synced" for item in list_payload["skills"])

    # skills show works for default overview and reference topics
    assert main(["skills", "show", "pipeline-operate", "--json"]) == 0
    overview_payload = json.loads(capfd.readouterr().out)
    assert overview_payload["topic"] == "overview"
    assert overview_payload["resource"] == "SKILL.md"

    assert (
        main(
            ["skills", "show", "pipeline-write", "--topic", "modal-execution", "--json"]
        )
        == 0
    )
    show_payload = json.loads(capfd.readouterr().out)
    assert show_payload["resource"] == "references/modal-execution.md"

    # Unknown skill and unknown topic emit structured error envelopes under --json
    assert main(["skills", "show", "nonexistent-skill", "--json"]) == 1
    err_payload = json.loads(capfd.readouterr().out)
    assert err_payload["code"] == ErrorCode.UNKNOWN_SKILL

    assert (
        main(["skills", "show", "pipeline-operate", "--topic", "../private", "--json"])
        == 1
    )
    topic_err = json.loads(capfd.readouterr().out)
    assert topic_err["code"] == ErrorCode.UNKNOWN_SKILL_TOPIC
    assert discovery_mod.SKILL_ENTRY_POINT_GROUP == "artisan.skills"
