"""Lightweight entry-point discovery and identity hashing for Artisan skills."""

from __future__ import annotations

import contextlib
import importlib.metadata
import importlib.resources
import importlib.util
import re
import tomllib
from dataclasses import dataclass
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Any, Never

import xxhash
import yaml  # type: ignore[import-untyped]

from artisan import __version__
from artisan.errors import ArtisanError, ErrorCode, suggest
from artisan.skills._models import (
    SkillOrigin,
    SkillRecord,
    SkillTopicContent,
    SkillTopicRecord,
)
from artisan.utils.hashing import compute_content_digest

SKILL_ENTRY_POINT_GROUP = "artisan.skills"
SKILL_NAME_PATTERN = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
MAX_SKILL_NAME_LENGTH = 64
MAX_SKILL_DESCRIPTION_LENGTH = 1024
_IGNORED_NAMES = frozenset({"__pycache__", ".DS_Store"})
_IGNORED_SUFFIXES = (".pyc", ".pyo")

# Preserve legacy pipeline-operate topic aliases and titles.
_PIPELINE_OPERATE_TOPICS: dict[str, tuple[str, str]] = {
    "assessment-and-comparison": (
        "Assessment and Comparison",
        "references/assessment-and-comparison.md",
    ),
    "evidence-exports": ("Evidence Exports", "references/evidence-exports.md"),
    "workflow": ("Operating Guide", "references/operating-guide.md"),
}


@dataclass(frozen=True, slots=True)
class SkillProviderRoot:
    """One skill root returned by an ``artisan.skills`` provider callable."""

    root: Traversable
    origin: SkillOrigin


@dataclass(frozen=True, slots=True)
class LoadedSkill:
    """In-memory representation of a discovered skill and its regular files."""

    record: SkillRecord
    files: dict[str, bytes]
    topic_resources: dict[str, str]
    topic_titles: dict[str, str]
    source_dir: Path | None = None


def canonicalize_dist_name(name: str) -> str:
    """Normalize a Python distribution name per PEP 503."""
    return re.sub(r"[-_.]+", "-", name).lower()


def _raise_unavailable(message: str, *, field: str = "skills") -> Never:
    raise ArtisanError(
        ErrorCode.OPERATING_GUIDANCE_UNAVAILABLE,
        message,
        error_type="config",
        field=field,
        hint="Check the installed package's bundled skills and entry-point configuration.",
        recovery_hint="REPORT_TO_USER",
    )


def _find_verified_source_skills_dir(
    package: str,
    *,
    dist_name: str,
    source_dirname: str,
) -> Path:
    """Resolve ``<checkout>/<source_dirname>`` only when verified against ``pyproject.toml``."""
    spec = importlib.util.find_spec(package)
    if spec is None:
        _raise_unavailable(f"Cannot locate package {package!r} for skills")

    expected_parts = tuple(package.split("."))
    candidate_path: Path | None = None
    if spec.submodule_search_locations:
        first_location = next(iter(spec.submodule_search_locations), None)
        if first_location is not None:
            candidate_path = Path(first_location).resolve()
    elif spec.origin is not None:
        candidate_path = Path(spec.origin).resolve().parent
        expected_parts = expected_parts[:-1]

    if candidate_path is None:
        _raise_unavailable(f"Package {package!r} has no filesystem path")

    if expected_parts:
        if candidate_path.parts[-len(expected_parts) :] != expected_parts:
            _raise_unavailable(
                f"Package {package!r} path does not match a verified source checkout"
            )
        pkg_parent = candidate_path.parents[len(expected_parts) - 1]
    else:
        pkg_parent = candidate_path
    candidate_roots = [pkg_parent]
    if pkg_parent.name == "src":
        candidate_roots.insert(0, pkg_parent.parent)

    expected_dist = canonicalize_dist_name(dist_name)
    for root in candidate_roots:
        pyproject = root / "pyproject.toml"
        if not pyproject.is_file():
            continue
        try:
            project = tomllib.loads(pyproject.read_text(encoding="utf-8")).get(
                "project"
            )
        except (OSError, UnicodeError, tomllib.TOMLDecodeError):
            _raise_unavailable(
                f"Invalid pyproject.toml while resolving skills for {dist_name!r}"
            )
        if not isinstance(project, dict):
            continue
        found_name = project.get("name")
        if (
            isinstance(found_name, str)
            and canonicalize_dist_name(found_name) == expected_dist
        ):
            skills_dir = root / source_dirname
            if skills_dir.is_dir() and skills_dir.resolve() == skills_dir:
                return skills_dir
            _raise_unavailable(
                f"Skills directory {source_dirname!r} is missing or invalid for {dist_name!r}"
            )

    _raise_unavailable(
        f"Could not resolve packaged or source-checkout skills for {dist_name!r}"
    )


def resolve_package_skills_root(
    package: str,
    *,
    dist_name: str,
    bundled_subdir: str = "_skills",
    source_dirname: str = "skills",
) -> SkillProviderRoot:
    """Resolve bundled wheel skills first, falling back to a verified source checkout.

    Args:
        package: Dotted Python package name whose resources hold ``bundled_subdir``.
        dist_name: Distribution name expected in ``pyproject.toml`` for editable checkouts.
        bundled_subdir: Relative subpath inside ``package`` for wheel-bundled skills.
        source_dirname: Checkout-relative directory name used for editable installs.

    Returns:
        ``SkillProviderRoot`` with ``origin="package"`` or ``origin="source_checkout"``.

    Raises:
        ArtisanError: Bundled resources are malformed or no verified skills root exists.
    """
    try:
        bundled = importlib.resources.files(package).joinpath(
            *bundled_subdir.split("/")
        )
    except (ModuleNotFoundError, TypeError, ValueError):
        bundled = None

    if bundled is not None:
        if bundled.is_dir():
            return SkillProviderRoot(root=bundled, origin="package")
        if bundled.is_file():
            _raise_unavailable(
                f"Bundled skills resource {bundled_subdir!r} in {package!r} is not a directory"
            )

    source_dir = _find_verified_source_skills_dir(
        package,
        dist_name=dist_name,
        source_dirname=source_dirname,
    )
    return SkillProviderRoot(root=source_dir, origin="source_checkout")


def parse_skill_frontmatter(text: str) -> tuple[dict[str, Any], str]:
    """Parse leading YAML frontmatter from ``SKILL.md`` text.

    Returns:
        Tuple of ``(frontmatter_dict, body_markdown)``.

    Raises:
        ValueError: Frontmatter is missing, unterminated, or not a YAML mapping.
    """
    lines = text.splitlines(keepends=True)
    if not lines or lines[0].strip() != "---":
        msg = "SKILL.md must start with YAML frontmatter delimited by '---'"
        raise ValueError(msg)

    closing_idx: int | None = None
    for idx in range(1, len(lines)):
        if lines[idx].strip() == "---":
            closing_idx = idx
            break
    if closing_idx is None:
        msg = "SKILL.md YAML frontmatter is missing a closing '---' delimiter"
        raise ValueError(msg)

    raw_yaml = "".join(lines[1:closing_idx])
    try:
        parsed = yaml.safe_load(raw_yaml)
    except yaml.YAMLError as exc:
        msg = f"Invalid YAML frontmatter: {exc}"
        raise ValueError(msg) from exc

    if not isinstance(parsed, dict):
        msg = "SKILL.md YAML frontmatter must be a mapping"
        raise ValueError(msg)
    body = "".join(lines[closing_idx + 1 :])
    return parsed, body


def validate_frontmatter_fields(
    frontmatter: dict[str, Any], expected_name: str
) -> tuple[str, str]:
    """Validate ``name`` and ``description`` frontmatter fields.

    Returns:
        Tuple of ``(name, description)``.

    Raises:
        ValueError: Required fields are missing, malformed, or mismatched.
    """
    name = frontmatter.get("name")
    if not isinstance(name, str) or not name.strip():
        msg = "Frontmatter 'name' must be a non-empty string"
        raise ValueError(msg)
    if len(name) > MAX_SKILL_NAME_LENGTH or not SKILL_NAME_PATTERN.fullmatch(name):
        msg = (
            f"Frontmatter 'name' {name!r} must be lowercase alphanumeric hyphen-separated "
            f"(1-{MAX_SKILL_NAME_LENGTH} chars)"
        )
        raise ValueError(msg)
    if name != expected_name:
        msg = f"Frontmatter 'name' ({name!r}) must match directory name ({expected_name!r})"
        raise ValueError(msg)

    description = frontmatter.get("description")
    if not isinstance(description, str) or not description.strip():
        msg = "Frontmatter 'description' must be a non-empty string"
        raise ValueError(msg)
    normalized_description = " ".join(description.split())
    if len(normalized_description) > MAX_SKILL_DESCRIPTION_LENGTH:
        msg = f"Frontmatter 'description' exceeds {MAX_SKILL_DESCRIPTION_LENGTH} characters"
        raise ValueError(msg)
    return name, normalized_description


def compute_skill_digest(files: dict[str, bytes]) -> str:
    """Compute deterministic ``xxh3_128`` digest over sorted ``(rel_path, bytes)``."""
    hasher = xxhash.xxh3_128(b"artisan-skill-v1")
    for rel_path in sorted(files):
        path_bytes = rel_path.encode("utf-8")
        content = files[rel_path]
        hasher.update(len(path_bytes).to_bytes(8, "big"))
        hasher.update(path_bytes)
        hasher.update(len(content).to_bytes(8, "big"))
        hasher.update(content)
    return hasher.hexdigest()


def collect_skill_files(skill_root: Traversable) -> dict[str, bytes]:
    """Collect regular files inside a skill directory keyed by POSIX relative path.

    Skips ``__pycache__``, ``.DS_Store``, and bytecode files. Rejects symlinks
    escaping the skill directory when backed by a filesystem ``Path``.
    """
    resolved_root = skill_root.resolve() if isinstance(skill_root, Path) else None
    collected: dict[str, bytes] = {}

    def _walk(node: Traversable, prefix: str) -> None:
        children = sorted(node.iterdir(), key=lambda child: child.name)
        for child in children:
            name = child.name
            if name in _IGNORED_NAMES or name.endswith(_IGNORED_SUFFIXES):
                continue
            if (
                resolved_root is not None
                and isinstance(child, Path)
                and child.is_symlink()
            ):
                target = child.resolve()
                if not target.is_relative_to(resolved_root):
                    msg = f"Symlink escapes skill directory: {child.name}"
                    raise ValueError(msg)
            rel = f"{prefix}/{name}" if prefix else name
            if child.is_dir():
                _walk(child, rel)
            elif child.is_file():
                collected[rel] = child.read_bytes()

    _walk(skill_root, "")
    return collected


def extract_markdown_title(markdown: str, fallback: str) -> str:
    """Extract the first level-1 Markdown heading (skipping YAML frontmatter)."""
    body = markdown
    if body.startswith("---"):
        with contextlib.suppress(ValueError):
            _, body = parse_skill_frontmatter(body)
    for line in body.splitlines():
        stripped = line.strip()
        if stripped.startswith("# "):
            heading = stripped[2:].strip()
            if heading:
                return heading
    return fallback.replace("-", " ").title()


def _build_topics(
    skill_name: str,
    files: dict[str, bytes],
) -> tuple[str, tuple[SkillTopicRecord, ...], dict[str, str], dict[str, str]]:
    """Build sorted topic metadata, resource map, and title map for one skill."""
    topic_resources: dict[str, str] = {}
    topic_titles: dict[str, str] = {}

    skill_md_raw = files["SKILL.md"]
    skill_md_text = skill_md_raw.decode("utf-8", errors="strict")
    topic_resources["overview"] = "SKILL.md"
    topic_titles["overview"] = extract_markdown_title(skill_md_text, skill_name)

    legacy_resource_to_topic: dict[str, tuple[str, str]] = {}
    if skill_name == "pipeline-operate":
        for topic_name, (title, resource) in _PIPELINE_OPERATE_TOPICS.items():
            legacy_resource_to_topic[resource] = (topic_name, title)

    for rel_path in sorted(files):
        parts = rel_path.split("/")
        if len(parts) == 2 and parts[0] == "references" and parts[1].endswith(".md"):
            raw = files[rel_path]
            text = raw.decode("utf-8", errors="strict")
            if rel_path in legacy_resource_to_topic:
                topic_name, title = legacy_resource_to_topic[rel_path]
            else:
                topic_name = parts[1][:-3]
                title = extract_markdown_title(text, topic_name)
            topic_resources[topic_name] = rel_path
            topic_titles[topic_name] = title

    default_topic = (
        "workflow"
        if skill_name == "pipeline-operate" and "workflow" in topic_resources
        else "overview"
    )

    records: list[SkillTopicRecord] = []
    for topic_name in sorted(topic_resources):
        resource = topic_resources[topic_name]
        raw = files[resource]
        records.append(
            SkillTopicRecord(
                topic=topic_name,
                title=topic_titles[topic_name],
                resource=resource,
                content_digest=compute_content_digest(raw),
                content_bytes=len(raw),
            )
        )
    return default_topic, tuple(records), topic_resources, topic_titles


def _load_provider_skills(
    provider_root: SkillProviderRoot,
    *,
    distribution: str,
    package_version: str,
) -> list[LoadedSkill]:
    """Load and validate all skills under one provider root."""
    root = provider_root.root
    if not root.is_dir():
        _raise_unavailable(
            f"Skills root for distribution {distribution!r} is not a directory"
        )

    resolved_root = root.resolve() if isinstance(root, Path) else None
    loaded: list[LoadedSkill] = []
    for child in sorted(root.iterdir(), key=lambda item: item.name):
        if child.name.startswith(".") or child.name in _IGNORED_NAMES:
            continue
        if not child.is_dir():
            continue
        if (
            resolved_root is not None
            and isinstance(child, Path)
            and child.is_symlink()
            and not child.resolve().is_relative_to(resolved_root)
        ):
            _raise_unavailable(
                f"Skill directory {child.name!r} escapes provider root for {distribution!r}"
            )
        skill_md = child.joinpath("SKILL.md")
        if not skill_md.is_file():
            continue

        try:
            files = collect_skill_files(child)
            raw_skill_md = files["SKILL.md"]
            text = raw_skill_md.decode("utf-8", errors="strict")
            frontmatter, _ = parse_skill_frontmatter(text)
            name, description = validate_frontmatter_fields(frontmatter, child.name)
            default_topic, topics, topic_resources, topic_titles = _build_topics(
                name, files
            )
        except (OSError, UnicodeError, ValueError, TypeError) as exc:
            _raise_unavailable(
                f"Invalid skill {child.name!r} in distribution {distribution!r}: {exc}"
            )

        record = SkillRecord(
            name=name,
            description=description,
            distribution=distribution,
            package_version=package_version,
            origin=provider_root.origin,
            content_digest=compute_skill_digest(files),
            files=tuple(sorted(files)),
            default_topic=default_topic,
            topics=topics,
        )
        source_dir = child.resolve() if isinstance(child, Path) else None
        loaded.append(
            LoadedSkill(
                record=record,
                files=files,
                topic_resources=topic_resources,
                topic_titles=topic_titles,
                source_dir=source_dir,
            )
        )
    return loaded


def _builtin_artisan_provider() -> tuple[str, str, SkillProviderRoot]:
    """Return Artisan's own built-in skill provider root."""
    root = resolve_package_skills_root(
        "artisan.inspection",
        dist_name="dexterity-artisan",
        bundled_subdir="_skills",
        source_dirname="skills",
    )
    return "dexterity-artisan", __version__, root


def _coerce_provider_root(value: Any, distribution: str) -> SkillProviderRoot:
    if isinstance(value, SkillProviderRoot):
        return value
    if isinstance(value, (Path, Traversable)):
        return SkillProviderRoot(root=value, origin="package")
    _raise_unavailable(
        f"Skills provider for {distribution!r} returned unsupported type {type(value).__name__}"
    )


def _iter_skill_providers() -> list[tuple[str, str, SkillProviderRoot]]:
    """Collect built-in Artisan skills plus installed ``artisan.skills`` entry points."""
    providers: list[tuple[str, str, SkillProviderRoot]] = [_builtin_artisan_provider()]
    seen_dists = {canonicalize_dist_name("dexterity-artisan")}

    entry_points = sorted(
        importlib.metadata.entry_points(group=SKILL_ENTRY_POINT_GROUP),
        key=lambda ep: (ep.name, ep.value),
    )
    for ep in entry_points:
        dist_name = ep.dist.name if ep.dist is not None else ep.name
        canonical = canonicalize_dist_name(dist_name)
        if canonical in seen_dists:
            continue
        seen_dists.add(canonical)
        dist_version = ep.dist.version if ep.dist is not None else "unknown"
        try:
            factory = ep.load()
            provider_root = _coerce_provider_root(factory(), dist_name)
        except ArtisanError:
            raise
        except Exception as exc:
            _raise_unavailable(
                f"Failed to load skills entry point {ep.name!r} ({dist_name}): {exc}"
            )
        providers.append((dist_name, dist_version, provider_root))

    return providers


def discover_loaded_skills() -> dict[str, LoadedSkill]:
    """Discover all installed skills keyed by name, failing on cross-package collisions."""
    discovered: dict[str, LoadedSkill] = {}
    for distribution, package_version, provider_root in _iter_skill_providers():
        for skill in _load_provider_skills(
            provider_root,
            distribution=distribution,
            package_version=package_version,
        ):
            existing = discovered.get(skill.record.name)
            if existing is not None:
                raise ArtisanError(
                    ErrorCode.SKILL_NAME_COLLISION,
                    (
                        f"Skill {skill.record.name!r} is provided by multiple distributions: "
                        f"{existing.record.distribution} and {skill.record.distribution}"
                    ),
                    error_type="config",
                    field="skills",
                    hint=(
                        "Rename the colliding skill in one distribution or uninstall "
                        "one of the conflicting packages."
                    ),
                    recovery_hint="CHECK_INPUT",
                )
            discovered[skill.record.name] = skill
    return dict(sorted(discovered.items()))


def discover_skills() -> tuple[SkillRecord, ...]:
    """Return sorted metadata records for all installed Artisan and downstream skills."""
    return tuple(skill.record for skill in discover_loaded_skills().values())


def discover_skill_directories() -> tuple[Path, ...]:
    """Return concrete filesystem provider roots for installed skills.

    Archive-only (non-filesystem) resources are skipped so filesystem-based
    consumers such as FastMCP's ``SkillsDirectoryProvider`` remain safe.
    """
    roots: list[Path] = []
    seen: set[Path] = set()
    for _, _, provider_root in _iter_skill_providers():
        if isinstance(provider_root.root, Path):
            resolved = provider_root.root.resolve()
            if resolved.is_dir() and resolved not in seen:
                seen.add(resolved)
                roots.append(resolved)
    return tuple(roots)


def resolve_skill(
    name: str, *, loaded: dict[str, LoadedSkill] | None = None
) -> LoadedSkill:
    """Look up one installed skill by name or raise ``ErrorCode.UNKNOWN_SKILL``."""
    skills = discover_loaded_skills() if loaded is None else loaded
    if type(name) is not str or name not in skills:
        suggestions = suggest(name, set(skills)) if type(name) is str else []
        raise ArtisanError(
            ErrorCode.UNKNOWN_SKILL,
            "Unknown skill",
            error_type="validation",
            field="name",
            hint="Run `artisan skills list` to see available installed skills.",
            suggestions=suggestions,
            recovery_hint="CHECK_INPUT",
        )
    return skills[name]


def read_skill_topic(
    name: str,
    topic: str | None = None,
    *,
    default_to_overview: bool = True,
) -> SkillTopicContent:
    """Read ``SKILL.md`` or a ``references/<stem>.md`` topic from one installed skill.

    Args:
        name: Installed skill name.
        topic: Topic name or reference stem. When ``None``, reads ``SKILL.md`` if
            ``default_to_overview=True`` or ``skill.record.default_topic`` otherwise.
        default_to_overview: Whether ``topic=None`` reads ``SKILL.md`` (``artisan skills show``)
            instead of the guide's default topic (``artisan guide show``).

    Returns:
        Complete decoded UTF-8 Markdown with raw-byte digest and attribution.

    Raises:
        ArtisanError: Skill or topic is unknown.
    """
    skill = resolve_skill(name)
    resolved_topic = (
        ("overview" if default_to_overview else skill.record.default_topic)
        if topic is None
        else topic
    )
    if type(resolved_topic) is not str:
        raise ArtisanError(
            ErrorCode.UNKNOWN_OPERATING_GUIDE_TOPIC,
            "Unknown operating guide topic",
            error_type="validation",
            field="topic",
            hint="List available topics and select one.",
            recovery_hint="CHECK_INPUT",
        )

    resource = skill.topic_resources.get(resolved_topic)
    canonical_topic = resolved_topic
    if resource is None:
        stem_resource = f"references/{resolved_topic}.md"
        if stem_resource in skill.files:
            resource = stem_resource
            for mapped_topic, mapped_res in skill.topic_resources.items():
                if mapped_res == stem_resource:
                    canonical_topic = mapped_topic
                    break

    if resource is None:
        raise ArtisanError(
            ErrorCode.UNKNOWN_OPERATING_GUIDE_TOPIC,
            "Unknown operating guide topic",
            error_type="validation",
            field="topic",
            hint="List the available topics for this skill and select one.",
            recovery_hint="CHECK_INPUT",
        )

    raw = skill.files[resource]
    markdown = raw.decode("utf-8", errors="strict")
    title = skill.topic_titles.get(
        canonical_topic, extract_markdown_title(markdown, canonical_topic)
    )
    return SkillTopicContent(
        name=skill.record.name,
        distribution=skill.record.distribution,
        package_version=skill.record.package_version,
        origin=skill.record.origin,
        topic=canonical_topic,
        title=title,
        resource=resource,
        content_digest=compute_content_digest(raw),
        content_bytes=len(raw),
        markdown=markdown,
    )
