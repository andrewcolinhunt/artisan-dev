"""Cross-agent skill discovery, validation, and workspace sync.

Provides lightweight entry-point discovery (``artisan.skills``), deterministic
skill digesting, offline validation, and canonical ``.agents/skills/`` syncing
without importing heavy storage, orchestration, or optional MCP modules.
"""

from __future__ import annotations

from artisan.skills._discovery import (
    SKILL_ENTRY_POINT_GROUP,
    SkillProviderRoot,
    discover_skill_directories,
    discover_skills,
    read_skill_topic,
    resolve_package_skills_root,
)
from artisan.skills._models import (
    ManagedSkillEntry,
    ProjectionMode,
    ProjectionName,
    SkillListResult,
    SkillOrigin,
    SkillRecord,
    SkillSyncEntryResult,
    SkillSyncManifest,
    SkillSyncReport,
    SkillSyncState,
    SkillTopicContent,
    SkillTopicRecord,
    SkillValidationIssue,
    SkillValidationReport,
)
from artisan.skills._sync import list_skills_with_status, sync_skills
from artisan.skills._validate import validate_skills

__all__ = [
    "SKILL_ENTRY_POINT_GROUP",
    "ManagedSkillEntry",
    "ProjectionMode",
    "ProjectionName",
    "SkillListResult",
    "SkillOrigin",
    "SkillProviderRoot",
    "SkillRecord",
    "SkillSyncEntryResult",
    "SkillSyncManifest",
    "SkillSyncReport",
    "SkillSyncState",
    "SkillTopicContent",
    "SkillTopicRecord",
    "SkillValidationIssue",
    "SkillValidationReport",
    "discover_skill_directories",
    "discover_skills",
    "list_skills_with_status",
    "read_skill_topic",
    "resolve_package_skills_root",
    "sync_skills",
    "validate_skills",
]
