"""Remove prepared environments that no process has used for a while.

An entry is judged under the exclusive form of the lock that its users share, so
one in use is never removed. It leaves the cache by a single rename and is deleted
afterwards, so an interrupted cleanup leaves nothing partial under an entry's name.
"""

from __future__ import annotations

import fcntl
import json
import logging
import os
import re
import stat
import subprocess
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from artisan.execution.environments.cache_entries import (
    DEPENDENCY_ENTRIES,
    SIF_ENTRIES,
    TARGET_ENTRIES,
    TRASH,
    delete_from_trash,
    move_to_trash,
    read_last_use,
    record_use,
    use_file,
)
from artisan.execution.environments.container_runtime import DockerRuntime
from artisan.schemas.execution.container_environment import PreparedOCIEnvironment
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
)

logger = logging.getLogger(__name__)

UNUSED_AFTER = timedelta(days=14)

_IMAGE_RECEIPTS = "oci"
_IMAGE_REPOSITORY = "artisan-environment"
# Dependencies follow targets, because a remaining target keeps its dependencies.
_EXPIRING = (TARGET_ENTRIES, DEPENDENCY_ENTRIES, SIF_ENTRIES)
_PERMANENT = ("modal", _IMAGE_RECEIPTS)
_RETIRED = (
    "builders",
    "builders-v2",
    "builders-v3",
    "command-witness",
    "native",
    "native-v2",
    "native-v3",
    "sif",
    "sif-v2",
    "sif-v3",
    "worker-qualification",
    "worker-qualification-v2",
    "worker-qualification-v3",
)
_KNOWN = frozenset((*_EXPIRING, *_PERMANENT, *_RETIRED, TRASH))
_KEY = re.compile(r"[0-9a-f]{64}")
_TRASHED = re.compile(r"[0-9a-f]{64}-[0-9a-f]{32}")


class _ResultModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class UnrecognizedFolder(_ResultModel):
    """A folder in the cache root that cleanup does not manage."""

    name: str
    size_bytes: int | None


class EnvironmentImage(_ResultModel):
    """One name of a local Docker image."""

    image_id: str
    name: str


class PruneResult(_ResultModel):
    """What one cleanup removed, or would remove, and what it left.

    Attributes:
        cache_root: The cleaned cache.
        dry_run: Whether the cache was left unchanged.
        removed: Entries, relative to the cache root. Names under ``trash`` are
            leftovers of an interrupted cleanup.
        in_use: Entries locked by a running process.
        kept: Entries that are recent, used by a remaining target, or seen for the
            first time.
        failures: Entries and images that could not be removed, with the reason.
        unrecognized: Folders that no cleanup option covers.
        retired_folders: Folders of earlier layouts, when their removal was not
            requested.
        removed_images: Docker images removed by ID or name.
        untraced_images: Environment images without a receipt in this cache.
        freed_bytes: Disk space of the removed entries, excluding files that have
            hard links elsewhere. None when it was not measured.
        entry_labels: Optional ``manifest:env`` labels read from metadata files
            of removed cache entries, keyed by relative entry path.
    """

    cache_root: Path
    dry_run: bool
    removed: tuple[str, ...] = ()
    in_use: tuple[str, ...] = ()
    kept: tuple[str, ...] = ()
    failures: tuple[str, ...] = ()
    unrecognized: tuple[UnrecognizedFolder, ...] = ()
    retired_folders: tuple[str, ...] = ()
    removed_images: tuple[str, ...] = ()
    untraced_images: tuple[EnvironmentImage, ...] = ()
    freed_bytes: int | None = None
    entry_labels: dict[str, str] = Field(default_factory=dict)

    def _format_entry(self, name: str) -> str:
        label = self.entry_labels.get(name)
        return f"  {name} ({label})" if label else f"  {name}"

    def format_text(self) -> str:
        """Describe the result for a terminal."""
        verb = "Would remove" if self.dry_run else "Removed"
        lines = [
            f"{verb} from {self.cache_root}: {len(self.removed)} "
            f"({_format_size(self.freed_bytes)})",
            *(self._format_entry(name) for name in self.removed),
            f"Kept: {len(self.in_use)} in use, {len(self.kept)} recent or still needed",
        ]
        if self.removed_images:
            lines += [
                f"{verb} Docker images: {len(self.removed_images)}",
                *(f"  {name}" for name in self.removed_images),
                "  Docker's build cache may still hold their space until you run "
                "`docker builder prune`",
            ]
        if self.untraced_images:
            lines.append("Left Docker images that have no receipt in this cache:")
            lines += [f"  {item.name} {item.image_id}" for item in self.untraced_images]
        if self.unrecognized:
            lines.append("Left folders that cleanup does not manage:")
            lines += [
                f"  {item.name} ({_format_size(item.size_bytes)})"
                for item in self.unrecognized
            ]
        if self.retired_folders:
            names = ", ".join(self.retired_folders)
            lines.append(f"Left folders of earlier layouts (see --retired): {names}")
        if self.failures:
            lines.append("Could not remove:")
            lines += [f"  {failure}" for failure in self.failures]
        return "\n".join(lines)


def prune_environments(
    cache_root: Path,
    *,
    older_than: timedelta = UNUSED_AFTER,
    dry_run: bool = False,
    retired: bool = False,
    docker: DockerRuntime | None = None,
    measure: bool = True,
) -> PruneResult:
    """Remove cache entries whose last use is older than a maximum age.

    An entry without a readable time of last use is kept and its age starts now.
    A problem with one entry is recorded in the result and does not stop the rest.

    Args:
        cache_root: Root of one Artisan environment cache. A folder that contains
            none of the cache's own folders is left untouched.
        older_than: How long an entry must have been unused.
        dry_run: Report what would be removed without changing anything.
        retired: Also remove every environment of earlier cache layouts, whatever
            its age. An older Artisan may still be using them.
        docker: Also remove Docker images that this cache prepared longer than
            ``older_than`` ago. Later uses of an image are not recorded.
        measure: Add up the freed space and the size of unrecognized folders.

    Returns:
        What was removed and what was left.

    Raises:
        OSError: When a cache folder cannot be listed.
        subprocess.SubprocessError: When Docker cannot be queried. Nothing has been
            removed in that case.
    """
    root = cache_root.resolve()
    if not any((root / name).is_dir() for name in _KNOWN):
        return PruneResult(cache_root=root, dry_run=dry_run)
    cleanup = _Cleanup(root, time.time() - older_than.total_seconds(), dry_run)
    cleanup.adopt_leftovers()
    untraced = () if docker is None else cleanup.expire_images(docker)
    for name in _EXPIRING:
        for entry in _entries(root / name):
            cleanup.expire(entry)
    if retired:
        for name in _RETIRED:
            cleanup.retire(root / name)
    freed = _unshared_bytes(cleanup.doomed) if measure else None
    if not dry_run:
        cleanup.delete_doomed()
    return PruneResult(
        cache_root=root,
        dry_run=dry_run,
        removed=cleanup.names(cleanup.removed),
        in_use=cleanup.names(cleanup.in_use),
        kept=cleanup.names(cleanup.kept),
        failures=tuple(cleanup.failures),
        unrecognized=_unrecognized_folders(root, measure=measure),
        retired_folders=()
        if retired
        else tuple(name for name in _RETIRED if (root / name).is_dir()),
        removed_images=tuple(cleanup.removed_images),
        untraced_images=untraced,
        freed_bytes=freed,
        entry_labels=dict(cleanup.entry_labels),
    )


def remove_unused_environments(cache_root: Path) -> None:
    """Clean up a cache after preparation, without ever failing the caller.

    Earlier layouts and Docker images are left alone, and sizes are not measured.
    """
    try:
        result = prune_environments(cache_root, measure=False)
    except Exception:
        logger.warning(f"Could not clean up {cache_root}", exc_info=True)
        return
    if result.removed:
        logger.info(
            f"Removed {len(result.removed)} environment cache entries unused for "
            f"{UNUSED_AFTER.days} days from {cache_root}: {', '.join(result.removed)}"
        )
    if result.failures:
        logger.warning(
            f"Could not clean up {len(result.failures)} entries in {cache_root}: "
            f"{'; '.join(result.failures)}"
        )


@dataclass
class _Cleanup:
    """One pass over a cache that records the outcome for every entry."""

    root: Path
    cutoff: float
    dry_run: bool
    removed: list[Path] = field(default_factory=list)
    in_use: list[Path] = field(default_factory=list)
    kept: list[Path] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)
    removed_images: list[str] = field(default_factory=list)
    doomed: list[Path] = field(default_factory=list)
    entry_labels: dict[str, str] = field(default_factory=dict)

    def names(self, entries: Iterable[Path]) -> tuple[str, ...]:
        """Name entries relative to the cache root."""
        return tuple(str(entry.relative_to(self.root)) for entry in entries)

    def adopt_leftovers(self) -> None:
        """Take over what interrupted cleanups left in the trash."""
        leftovers = _entries(self.root / TRASH, _TRASHED)
        for leftover in leftovers:
            label = _entry_label(leftover)
            if label is not None:
                self.entry_labels[str(leftover.relative_to(self.root))] = label
        self.removed += leftovers
        self.doomed += leftovers

    def expire(self, entry: Path) -> None:
        """Remove an entry unless it is in use, recent or still needed."""
        lock_file = use_file(entry)
        with (
            self._attempt(entry),
            _exclusive_lock(lock_file, create=not self.dry_run) as lock,
        ):
            if not entry.is_dir():
                return
            if lock is None or self._is_recent(lock) or self._is_needed(entry):
                self.kept.append(entry)
            else:
                self._take(entry)

    def retire(self, folder: Path) -> None:
        """Remove the entries and lock files of an earlier layout's folder.

        The only visible sign of an older Artisan is a held preparation lock.
        """
        names = (child.name for child in _children(folder))
        stems = {name.removeprefix(".").removesuffix(".lock") for name in names}
        keys = sorted(filter(_KEY.fullmatch, stems))
        for key in keys:
            entry, lock_file = folder / key, folder / f".{key}.lock"
            with self._attempt(entry), _exclusive_lock(lock_file, create=False):
                if _is_own_folder(entry):
                    self._take(entry)
                if not self.dry_run:
                    lock_file.unlink(missing_ok=True)
        if keys and not self.dry_run:
            with suppress(OSError):
                folder.rmdir()

    def expire_images(self, docker: DockerRuntime) -> tuple[EnvironmentImage, ...]:
        """Remove expired images with their receipts and return untraced images."""
        engine = docker.output(["info", "--format", "{{.ID}}"]).strip()
        images = _docker_images(docker)
        traced: set[EnvironmentImage] = set()
        for entry in _entries(self.root / _IMAGE_RECEIPTS):
            receipt = entry / "binding.json"
            if not receipt.is_file():
                continue
            with self._attempt(entry):
                target = PreparedOCIEnvironment.model_validate_json(
                    receipt.read_bytes()
                )
                if target.build_runtime.engine_id != engine:
                    continue
                # Preparation tags the built image with the receipt's key, then
                # commits a labelled image from it and records that one's ID.
                built = f"{_IMAGE_REPOSITORY}:{entry.name}"
                labelled = {i for i in images if i.image_id == target.image_id}
                unlabelled = {i for i in images if i.name == built} - labelled
                traced |= labelled | unlabelled
                # Nothing can set this time back, unlike the modified time.
                if receipt.stat().st_ctime < self.cutoff:
                    references = [target.image_id] if labelled else []
                    references += [built] if unlabelled else []
                    self._remove_images(docker, references)
                    self._take(entry)
        return tuple(
            image
            for image in images
            if image.name.startswith(f"{_IMAGE_REPOSITORY}:") and image not in traced
        )

    def delete_doomed(self) -> None:
        """Delete everything that was moved to the trash."""
        for path in self.doomed:
            with self._attempt(path):
                delete_from_trash(path)

    def _take(self, entry: Path) -> None:
        label = _entry_label(entry)
        self.doomed.append(entry if self.dry_run else move_to_trash(entry))
        self.removed.append(entry)
        if label is not None:
            self.entry_labels[str(entry.relative_to(self.root))] = label

    def _is_recent(self, lock: int) -> bool:
        last_use = read_last_use(lock)
        if last_use is None:
            if not self.dry_run:
                os.ftruncate(lock, 0)
                record_use(lock)
            return True
        return last_use >= self.cutoff

    def _is_needed(self, entry: Path) -> bool:
        """Report whether a remaining target runs on a dependency entry.

        Preparing a target first locks its dependencies. Reading the records under
        the dependency entry's exclusive lock therefore misses no target.
        """
        if entry.parent.name != DEPENDENCY_ENTRIES:
            return False
        for target in _children(self.root / TARGET_ENTRIES):
            if target in self.removed:
                continue
            try:
                record = json.loads((target / NATIVE_BINDING_FILENAME).read_bytes())
                needed = Path(record["workspace"]).name
            except (FileNotFoundError, NotADirectoryError):
                continue
            except (OSError, ValueError, KeyError, TypeError):
                return True
            if needed == entry.name:
                return True
        return False

    def _remove_images(self, docker: DockerRuntime, references: list[str]) -> None:
        if references and not self.dry_run:
            completed = subprocess.run(
                [*docker.command, "image", "rm", *references],
                check=False,
                capture_output=True,
                text=True,
                timeout=300,
            )
            if completed.returncode:
                raise OSError(completed.stderr.strip())
        self.removed_images += references

    @contextmanager
    def _attempt(self, entry: Path) -> Iterator[None]:
        """Record why an entry stays and let cleanup continue with the next one."""
        try:
            yield
        except BlockingIOError:
            self.in_use.append(entry)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            self.failures.append(f"{entry.relative_to(self.root)}: {error}")


@contextmanager
def _exclusive_lock(path: Path, *, create: bool) -> Iterator[int | None]:
    """Hold a file's exclusive lock, or yield None when the file does not exist.

    Raises:
        BlockingIOError: When a process holds the lock, including this one.
    """
    try:
        descriptor = os.open(path, os.O_RDWR | (os.O_CREAT if create else 0), 0o666)
    except FileNotFoundError:
        descriptor = None
    if descriptor is None:
        yield None
        return
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield descriptor
    finally:
        os.close(descriptor)


def _children(folder: Path) -> list[Path]:
    try:
        return sorted(folder.iterdir())
    except (FileNotFoundError, NotADirectoryError):
        return []


def _is_own_folder(path: Path) -> bool:
    return path.is_dir() and not path.is_symlink()


def _entries(folder: Path, name: re.Pattern[str] = _KEY) -> list[Path]:
    """List the folders whose complete name matches a key pattern."""
    return [
        child
        for child in _children(folder)
        if name.fullmatch(child.name) and _is_own_folder(child)
    ]


def _unrecognized_folders(
    root: Path, *, measure: bool
) -> tuple[UnrecognizedFolder, ...]:
    return tuple(
        UnrecognizedFolder(
            name=child.name, size_bytes=_unshared_bytes([child]) if measure else None
        )
        for child in _children(root)
        if child.name not in _KNOWN and _is_own_folder(child)
    )


def _docker_images(docker: DockerRuntime) -> tuple[EnvironmentImage, ...]:
    listing = docker.output(
        [
            "image",
            "ls",
            "--all",
            "--no-trunc",
            "--format",
            "{{.ID}} {{.Repository}}:{{.Tag}}",
        ]
    )
    pairs = (line.split(maxsplit=1) for line in listing.splitlines())
    return tuple(EnvironmentImage(image_id=pair[0], name=pair[1]) for pair in pairs)


def _unshared_bytes(folders: Iterable[Path]) -> int:
    """Add up the disk space that deleting folders frees.

    A file counts once, and only when all of its hard links are in the folders.
    """
    total = 0
    unseen_links: dict[tuple[int, int], int] = {}
    for status in _statuses(folders):
        inode = (status.st_dev, status.st_ino)
        links = unseen_links.pop(inode, status.st_nlink)
        if links == 1 or stat.S_ISDIR(status.st_mode):
            total += status.st_blocks * 512
        else:
            unseen_links[inode] = links - 1
    return total


def _statuses(folders: Iterable[Path]) -> Iterator[os.stat_result]:
    """Yield the status of every file and folder that can be read."""
    pending = [str(folder) for folder in folders]
    while pending:
        folder = pending.pop()
        with suppress(OSError):
            yield os.lstat(folder)
            with os.scandir(folder) as children:
                for child in children:
                    if child.is_dir(follow_symlinks=False):
                        pending.append(child.path)
                    else:
                        yield child.stat(follow_symlinks=False)


def _entry_label(entry: Path) -> str | None:
    """Return a concise ``manifest:env`` label from an entry's metadata, if readable."""
    for filename in (
        NATIVE_BINDING_FILENAME,
        NATIVE_DEPENDENCIES_FILENAME,
        "binding.json",
    ):
        record_path = entry / filename
        if record_path.is_symlink() or not record_path.is_file():
            continue
        try:
            data = json.loads(record_path.read_bytes())
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict):
            continue
        label = _label_from_metadata(data)
        if label is not None:
            return label
    return None


def _label_from_metadata(data: dict[str, object]) -> str | None:
    """Extract ``manifest_name:name`` from native, dependency, OCI, or SIF records."""
    candidate: object = data
    if isinstance(data.get("oci"), dict):
        candidate = data["oci"]
    if isinstance(candidate, dict) and isinstance(candidate.get("native"), dict):
        candidate = candidate["native"]
    if isinstance(candidate, dict) and isinstance(candidate.get("source"), dict):
        candidate = candidate["source"]
    if not isinstance(candidate, dict):
        return None
    manifest = candidate.get("manifest_name")
    env_name = candidate.get("name")
    if (
        isinstance(manifest, str)
        and manifest
        and isinstance(env_name, str)
        and env_name
    ):
        return f"{Path(manifest).name}:{env_name}"
    return None


def _format_size(size_bytes: int | None) -> str:
    if size_bytes is None:
        return "size not measured"
    return f"{size_bytes / 2**20:,.1f} MiB"
