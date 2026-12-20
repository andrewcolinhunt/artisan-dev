"""Deterministic workspace skill sync, sticky projections, and drift checks."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

from pydantic import ValidationError

from artisan import __version__
from artisan.errors import ArtisanError, ErrorCode
from artisan.skills._discovery import (
    LoadedSkill,
    collect_skill_files,
    compute_skill_digest,
    discover_loaded_skills,
)
from artisan.skills._models import (
    ManagedSkillEntry,
    ProjectionMode,
    ProjectionName,
    SkillListResult,
    SkillRecord,
    SkillSyncEntryResult,
    SkillSyncManifest,
    SkillSyncReport,
    SkillSyncState,
)

MANIFEST_FILENAME = ".artisan-skills.json"
DEFAULT_TARGET_DIR = Path(".agents/skills")
SUPPORTED_PROJECTIONS: tuple[ProjectionName, ...] = ("claude", "windsurf")
_PROJECTION_REL_PATHS: dict[ProjectionName, tuple[str, str]] = {
    "claude": (".claude", "skills"),
    "windsurf": (".windsurf", "skills"),
}


def _manifest_path(target_dir: Path) -> Path:
    return target_dir / MANIFEST_FILENAME


def _workspace_root_for(target_dir: Path) -> Path:
    resolved = target_dir.resolve()
    if resolved.name == "skills" and resolved.parent.name == ".agents":
        return resolved.parent.parent
    return resolved.parent


def _projection_dir(target_dir: Path, projection: ProjectionName) -> Path:
    parts = _PROJECTION_REL_PATHS[projection]
    return _workspace_root_for(target_dir).joinpath(*parts)


def _read_manifest(target_dir: Path) -> SkillSyncManifest | None:
    path = _manifest_path(target_dir)
    if not path.exists() and not path.is_symlink():
        return None
    if not path.is_file() or path.is_symlink():
        raise ArtisanError(
            ErrorCode.SKILL_SYNC_FAILED,
            f"Skill sync manifest is not a regular file: {path}",
            error_type="config",
            field="target_dir",
            hint="Remove or repair .artisan-skills.json and re-run `artisan skills sync`.",
            recovery_hint="CHECK_INPUT",
        )
    try:
        return SkillSyncManifest.model_validate_json(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValidationError) as exc:
        raise ArtisanError(
            ErrorCode.SKILL_SYNC_FAILED,
            f"Invalid skill sync manifest at {path}: {exc}",
            error_type="config",
            field="target_dir",
            hint="Fix or delete .artisan-skills.json and re-run `artisan skills sync`.",
            recovery_hint="CHECK_INPUT",
        ) from None


def _write_manifest(target_dir: Path, manifest: SkillSyncManifest) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    payload = manifest.model_dump(mode="json")
    payload["projections"] = sorted(payload["projections"])
    payload["skills"] = {
        name: payload["skills"][name] for name in sorted(payload["skills"])
    }
    text = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    _manifest_path(target_dir).write_text(text, encoding="utf-8")


def _remove_path(path: Path) -> None:
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


def _write_skill_files(destination: Path, files: dict[str, bytes]) -> None:
    _remove_path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    for rel_path in sorted(files):
        file_path = destination.joinpath(*rel_path.split("/"))
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_bytes(files[rel_path])


def _directory_matches_files(directory: Path, expected_digest: str) -> bool:
    if directory.is_symlink() or not directory.is_dir():
        return False
    try:
        actual_files = collect_skill_files(directory)
    except (OSError, ValueError):
        return False
    return compute_skill_digest(actual_files) == expected_digest


def _expected_relative_symlink(canonical_skill_dir: Path, proj_root: Path) -> str:
    return Path(
        os.path.relpath(canonical_skill_dir.resolve(), proj_root.resolve())
    ).as_posix()


def _projection_matches(
    *,
    canonical_skill_dir: Path,
    proj_root: Path,
    skill_name: str,
    expected_digest: str,
    mode: ProjectionMode,
) -> bool:
    proj_entry = proj_root / skill_name
    if mode == "symlink":
        if not proj_entry.is_symlink():
            return False
        expected_target = _expected_relative_symlink(canonical_skill_dir, proj_root)
        actual_link = os.readlink(proj_entry)
        if actual_link != expected_target:
            return False
        return (
            proj_entry.exists()
            and proj_entry.resolve() == canonical_skill_dir.resolve()
        )
    return _directory_matches_files(proj_entry, expected_digest)


def _resolve_effective_projections(
    existing: SkillSyncManifest | None,
    *,
    claude: bool | None,
    windsurf: bool | None,
    all_agents: bool,
    copy: bool | None,
) -> tuple[tuple[ProjectionName, ...], ProjectionMode]:
    active: set[ProjectionName] = (
        set(existing.projections) if existing is not None else set()
    )
    if all_agents:
        active.update(SUPPORTED_PROJECTIONS)
    if claude is True:
        active.add("claude")
    elif claude is False:
        active.discard("claude")
    if windsurf is True:
        active.add("windsurf")
    elif windsurf is False:
        active.discard("windsurf")

    if copy is True:
        mode: ProjectionMode = "copy"
    elif copy is False:
        mode = "symlink"
    elif existing is not None:
        mode = existing.projection_mode
    else:
        mode = "symlink"

    ordered = tuple(sorted(active))
    return ordered, mode


def list_skills_with_status(target_dir: str | Path | None = None) -> SkillListResult:
    """List installed skills along with workspace sync status when available."""
    loaded = discover_loaded_skills()
    resolved_target = DEFAULT_TARGET_DIR if target_dir is None else Path(target_dir)
    manifest = _read_manifest(resolved_target)

    records: list[SkillRecord] = []
    for name, skill in loaded.items():
        sync_state = _compute_skill_sync_state(
            name=name,
            skill=skill,
            target_dir=resolved_target,
            manifest=manifest,
        )
        records.append(skill.record.model_copy(update={"sync_state": sync_state}))

    return SkillListResult(
        artisan_version=__version__,
        target_dir=str(resolved_target),
        manifest_present=manifest is not None,
        projections=manifest.projections if manifest is not None else (),
        projection_mode=manifest.projection_mode if manifest is not None else None,
        skills=tuple(records),
    )


def _compute_skill_sync_state(
    *,
    name: str,
    skill: LoadedSkill,
    target_dir: Path,
    manifest: SkillSyncManifest | None,
) -> SkillSyncState | None:
    skill_dir = target_dir / name
    exists = skill_dir.exists() or skill_dir.is_symlink()
    if manifest is None:
        return "local_override" if exists else None
    entry = manifest.skills.get(name)
    if entry is None:
        return "local_override" if exists else "missing"
    if not exists:
        return "missing"
    if entry.content_digest != skill.record.content_digest:
        return "outdated"
    if not _directory_matches_files(skill_dir, skill.record.content_digest):
        return "outdated"
    for projection in manifest.projections:
        proj_root = _projection_dir(target_dir, projection)
        if not _projection_matches(
            canonical_skill_dir=skill_dir,
            proj_root=proj_root,
            skill_name=name,
            expected_digest=skill.record.content_digest,
            mode=manifest.projection_mode,
        ):
            return "outdated"
    return "synced"


def _apply_projection(
    *,
    canonical_skill_dir: Path,
    proj_root: Path,
    skill: LoadedSkill,
    mode: ProjectionMode,
    was_managed_projection: bool,
    force: bool,
) -> bool:
    """Materialize one projection entry; return False if blocked by an unmanaged local path."""
    proj_root.mkdir(parents=True, exist_ok=True)
    proj_entry = proj_root / skill.record.name
    expected_link = _expected_relative_symlink(canonical_skill_dir, proj_root)

    if proj_entry.exists() or proj_entry.is_symlink():
        already_expected_link = (
            proj_entry.is_symlink() and os.readlink(proj_entry) == expected_link
        )
        if not was_managed_projection and not already_expected_link and not force:
            return False
        _remove_path(proj_entry)

    if mode == "symlink":
        proj_entry.symlink_to(expected_link)
    else:
        _write_skill_files(proj_entry, skill.files)
    return True


def sync_skills(
    *,
    target_dir: str | Path = DEFAULT_TARGET_DIR,
    claude: bool | None = None,
    windsurf: bool | None = None,
    all_agents: bool = False,
    copy: bool | None = None,
    check: bool = False,
    force: bool = False,
) -> SkillSyncReport:
    """Materialize installed skills into ``target_dir`` and configured projections.

    Args:
        target_dir: Canonical directory for managed copies (default ``.agents/skills``).
        claude: ``True`` to enable ``.claude/skills`` projection, ``False`` to disable,
            ``None`` to preserve existing manifest setting (disabled by default).
        windsurf: ``True`` to enable ``.windsurf/skills`` projection, ``False`` to
            disable, ``None`` to preserve existing manifest setting.
        all_agents: Enable all supported projections (``claude`` and ``windsurf``).
        copy: ``True`` for real file copies in projections, ``False`` for symlinks,
            ``None`` to preserve existing manifest setting (default ``"symlink"``).
        check: Read-only drift check with zero filesystem writes.
        force: Adopt unmanaged colliding skill directories in ``target_dir`` or
            projection directories.

    Returns:
        Structured ``SkillSyncReport`` describing synced, drifted, or overridden skills.
    """
    target = Path(target_dir)
    loaded = discover_loaded_skills()
    existing = _read_manifest(target)
    effective_projections, effective_mode = _resolve_effective_projections(
        existing,
        claude=claude,
        windsurf=windsurf,
        all_agents=all_agents,
        copy=copy,
    )

    if check:
        return _check_sync_state(
            target=target,
            loaded=loaded,
            existing=existing,
            effective_projections=effective_projections,
            effective_mode=effective_mode,
        )

    return _apply_sync(
        target=target,
        loaded=loaded,
        existing=existing,
        effective_projections=effective_projections,
        effective_mode=effective_mode,
        force=force,
    )


def _check_sync_state(
    *,
    target: Path,
    loaded: dict[str, LoadedSkill],
    existing: SkillSyncManifest | None,
    effective_projections: tuple[ProjectionName, ...],
    effective_mode: ProjectionMode,
) -> SkillSyncReport:
    existing_skills = existing.skills if existing is not None else {}
    existing_projections = set(existing.projections) if existing is not None else set()

    entries: list[SkillSyncEntryResult] = []
    missing: list[str] = []
    outdated: list[str] = []
    extra_managed: list[str] = []
    broken_projection: list[str] = []
    local_override: list[str] = []

    config_mismatch = existing is not None and (
        tuple(sorted(existing.projections)) != effective_projections
        or existing.projection_mode != effective_mode
    )

    for name, skill in loaded.items():
        skill_dir = target / name
        dir_exists = skill_dir.exists() or skill_dir.is_symlink()
        managed_entry = existing_skills.get(name)

        if managed_entry is None:
            if dir_exists:
                local_override.append(name)
                entries.append(
                    SkillSyncEntryResult(
                        name=name,
                        distribution=skill.record.distribution,
                        status="local_override",
                        detail="Unmanaged local skill preserved",
                    )
                )
            else:
                missing.append(name)
                entries.append(
                    SkillSyncEntryResult(
                        name=name,
                        distribution=skill.record.distribution,
                        status="missing",
                        detail="Managed copy missing from workspace",
                    )
                )
            continue

        if not dir_exists:
            missing.append(name)
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="missing",
                    detail="Managed skill directory missing on disk",
                )
            )
            continue

        if (
            managed_entry.content_digest != skill.record.content_digest
            or not _directory_matches_files(skill_dir, skill.record.content_digest)
        ):
            outdated.append(name)
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="outdated",
                    detail="Installed skill content differs from workspace copy",
                )
            )
            continue

        proj_broken = config_mismatch
        for projection in effective_projections:
            proj_root = _projection_dir(target, projection)
            if not _projection_matches(
                canonical_skill_dir=skill_dir,
                proj_root=proj_root,
                skill_name=name,
                expected_digest=skill.record.content_digest,
                mode=effective_mode,
            ):
                proj_broken = True
                break

        for disabled in sorted(existing_projections - set(effective_projections)):
            disabled_entry = _projection_dir(target, disabled) / name
            if disabled_entry.exists() or disabled_entry.is_symlink():
                proj_broken = True
                break

        if proj_broken:
            broken_projection.append(name)
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="broken_projection",
                    detail="Projection link or copy is missing, stale, or mismatched",
                )
            )
        else:
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="synced",
                )
            )

    for old_name in sorted(existing_skills):
        if old_name not in loaded:
            extra_managed.append(old_name)
            entries.append(
                SkillSyncEntryResult(
                    name=old_name,
                    distribution=existing_skills[old_name].distribution,
                    status="extra_managed",
                    detail="Managed skill is no longer provided by installed packages",
                )
            )

    in_sync = (
        not missing
        and not outdated
        and not extra_managed
        and not broken_projection
        and not config_mismatch
        and (existing is not None or len(loaded) == len(local_override))
    )

    return SkillSyncReport(
        check_only=True,
        in_sync=in_sync,
        target_dir=str(target),
        projections=effective_projections,
        projection_mode=effective_mode,
        entries=tuple(entries),
        missing=tuple(missing),
        outdated=tuple(outdated),
        extra_managed=tuple(extra_managed),
        broken_projection=tuple(broken_projection),
        local_override=tuple(local_override),
    )


def _apply_sync(
    *,
    target: Path,
    loaded: dict[str, LoadedSkill],
    existing: SkillSyncManifest | None,
    effective_projections: tuple[ProjectionName, ...],
    effective_mode: ProjectionMode,
    force: bool,
) -> SkillSyncReport:
    existing_skills = existing.skills if existing is not None else {}
    previous_projections = set(existing.projections) if existing is not None else set()

    target.mkdir(parents=True, exist_ok=True)
    new_managed: dict[str, ManagedSkillEntry] = {}
    entries: list[SkillSyncEntryResult] = []
    local_override: list[str] = []
    broken_projection: list[str] = []

    # Remove projections that were explicitly disabled (only for previously managed skills).
    for disabled in sorted(previous_projections - set(effective_projections)):
        proj_root = _projection_dir(target, disabled)
        for old_name in sorted(existing_skills):
            entry_path = proj_root / old_name
            if entry_path.exists() or entry_path.is_symlink():
                _remove_path(entry_path)

    # Prune managed skills removed from installed packages.
    for old_name in sorted(existing_skills):
        if old_name in loaded:
            continue
        _remove_path(target / old_name)
        for projection in sorted(previous_projections | set(effective_projections)):
            proj_entry = _projection_dir(target, projection) / old_name
            if proj_entry.exists() or proj_entry.is_symlink():
                _remove_path(proj_entry)
        entries.append(
            SkillSyncEntryResult(
                name=old_name,
                distribution=existing_skills[old_name].distribution,
                status="removed",
            )
        )

    # Sync each discovered skill.
    for name, skill in loaded.items():
        skill_dir = target / name
        dir_exists = skill_dir.exists() or skill_dir.is_symlink()
        was_managed = name in existing_skills

        if not was_managed and dir_exists and not force:
            local_override.append(name)
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="local_override",
                    detail="Unmanaged local skill preserved; pass --force to adopt",
                )
            )
            continue

        needs_write = not was_managed or not _directory_matches_files(
            skill_dir, skill.record.content_digest
        )
        if needs_write:
            _write_skill_files(skill_dir, skill.files)

        proj_conflict = False
        for projection in effective_projections:
            proj_root = _projection_dir(target, projection)
            was_managed_proj = was_managed and projection in previous_projections
            applied = _apply_projection(
                canonical_skill_dir=skill_dir,
                proj_root=proj_root,
                skill=skill,
                mode=effective_mode,
                was_managed_projection=was_managed_proj,
                force=force,
            )
            if not applied:
                proj_conflict = True

        new_managed[name] = ManagedSkillEntry(
            distribution=skill.record.distribution,
            package_version=skill.record.package_version,
            origin=skill.record.origin,
            content_digest=skill.record.content_digest,
            files=skill.record.files,
        )

        if proj_conflict:
            broken_projection.append(name)
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="broken_projection",
                    detail="Unmanaged local path in projection directory preserved; pass --force to replace",
                )
            )
        elif not was_managed:
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="created",
                )
            )
        elif needs_write:
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="updated",
                )
            )
        else:
            entries.append(
                SkillSyncEntryResult(
                    name=name,
                    distribution=skill.record.distribution,
                    status="synced",
                )
            )

    manifest = SkillSyncManifest(
        format_version=1,
        projections=effective_projections,
        projection_mode=effective_mode,
        skills=new_managed,
    )
    _write_manifest(target, manifest)

    return SkillSyncReport(
        check_only=False,
        in_sync=len(broken_projection) == 0,
        target_dir=str(target),
        projections=effective_projections,
        projection_mode=effective_mode,
        entries=tuple(entries),
        broken_projection=tuple(broken_projection),
        local_override=tuple(local_override),
    )
