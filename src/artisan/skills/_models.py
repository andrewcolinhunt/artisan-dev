"""Strict Pydantic models for skill discovery, syncing, and validation."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

type SkillOrigin = Literal["package", "source_checkout"]
type ProjectionName = Literal["claude", "windsurf"]
type ProjectionMode = Literal["symlink", "copy"]
type SkillSyncState = Literal["synced", "outdated", "missing", "local_override"]


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class SkillTopicRecord(_StrictModel):
    """Metadata for one readable Markdown topic inside a skill."""

    topic: str
    title: str
    resource: str
    digest_algorithm: Literal["xxh3_128"] = "xxh3_128"
    content_digest: str = Field(pattern=r"^[0-9a-f]{32}$")
    content_bytes: int = Field(ge=0)


class SkillRecord(_StrictModel):
    """Summary metadata for one discovered skill."""

    name: str
    description: str
    distribution: str
    package_version: str
    origin: SkillOrigin
    digest_algorithm: Literal["xxh3_128"] = "xxh3_128"
    content_digest: str = Field(pattern=r"^[0-9a-f]{32}$")
    files: tuple[str, ...]
    default_topic: str
    topics: tuple[SkillTopicRecord, ...]
    sync_state: SkillSyncState | None = None


class SkillListResult(_StrictModel):
    """Result payload for listing discovered skills."""

    artisan_version: str
    target_dir: str | None = None
    manifest_present: bool = False
    projections: tuple[ProjectionName, ...] = ()
    projection_mode: ProjectionMode | None = None
    skills: tuple[SkillRecord, ...]


class SkillTopicContent(_StrictModel):
    """Complete decoded Markdown content for one skill topic."""

    name: str
    distribution: str
    package_version: str
    origin: SkillOrigin
    topic: str
    title: str
    resource: str
    digest_algorithm: Literal["xxh3_128"] = "xxh3_128"
    content_digest: str = Field(pattern=r"^[0-9a-f]{32}$")
    content_bytes: int = Field(ge=0)
    markdown: str


class ManagedSkillEntry(_StrictModel):
    """Deterministic manifest entry for one managed skill copy."""

    distribution: str
    package_version: str
    origin: SkillOrigin
    content_digest: str = Field(pattern=r"^[0-9a-f]{32}$")
    files: tuple[str, ...]


class SkillSyncManifest(_StrictModel):
    """Portable workspace manifest stored in ``.agents/skills/.artisan-skills.json``."""

    format_version: Literal[1] = 1
    projections: tuple[ProjectionName, ...] = ()
    projection_mode: ProjectionMode = "symlink"
    skills: dict[str, ManagedSkillEntry] = Field(default_factory=dict)


class SkillSyncEntryResult(_StrictModel):
    """Outcome for one skill during sync or check."""

    name: str
    distribution: str | None = None
    status: Literal[
        "synced",
        "created",
        "updated",
        "removed",
        "missing",
        "outdated",
        "extra_managed",
        "local_override",
        "broken_projection",
    ]
    detail: str | None = None


class SkillSyncReport(_StrictModel):
    """Structured result for ``artisan skills sync`` and ``--check``."""

    check_only: bool
    in_sync: bool
    target_dir: str
    projections: tuple[ProjectionName, ...]
    projection_mode: ProjectionMode
    entries: tuple[SkillSyncEntryResult, ...]
    missing: tuple[str, ...] = ()
    outdated: tuple[str, ...] = ()
    extra_managed: tuple[str, ...] = ()
    broken_projection: tuple[str, ...] = ()
    local_override: tuple[str, ...] = ()


class SkillValidationIssue(_StrictModel):
    """One validation finding in a skill directory."""

    skill: str
    file: str
    code: str
    message: str


class SkillValidationReport(_StrictModel):
    """Structured validation result for ``artisan skills validate``."""

    valid: bool
    path: str
    checked_skills: tuple[str, ...]
    issues: tuple[SkillValidationIssue, ...]
