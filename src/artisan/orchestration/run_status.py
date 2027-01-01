"""Composite run status — per-step current state plus the run rollup.

Composes durable lifecycle and unit counts with optional diagnostic progress
and dispatch receipts. Pending and running attempts remain visible to polling
readers. The core reader, ``inspect_pipeline``, and CLI ``artisan status``
share these shapes as one contract.
"""

from __future__ import annotations

import os
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import BaseModel, Field

from artisan.schemas.execution.cache_reuse import CACHE_REUSE_KEY, CacheReuse
from artisan.schemas.execution.progress import ActiveUnitProgress
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepStatus,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fsspec import AbstractFileSystem

    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.storage._retained_publication import PublicationExport


class RunStepStatus(BaseModel):
    """Current state of one logical pipeline step.

    Fields mirror ``inspect_pipeline`` columns plus durable unit progress,
    cancellation / ownership-resolution state, and bounded best-effort in-unit
    heartbeats.

    Attributes:
        step_number: The step's number within the run.
        step_name: The step name.
        status: Authoritative lifecycle status.
        skip_reason: Reason the step was skipped, if recorded.
        produced: Human summary of what the step produced.
        duration: Human-readable duration or live elapsed time (e.g. ``"1.2s"``).
        step_run_id: Authoritative attempt identifier.
        cancellation_status: Persisted cancellation evidence, if any.
        ownership_resolved: Whether an operator-confirmed ``OwnershipResolution``
            resolves ``CancellationStatus.UNKNOWN`` for this attempt.
        started_at: ISO timestamp when this attempt entered ``running`` (or ``pending``).
        elapsed_seconds: Durable duration for terminal steps or live elapsed
            seconds for nonterminal steps on a live store.
        total_units: Admitted unit count.
        accepted_units: Newly executed winning units committed or selected.
        reused_units: Units satisfied via cache reuse.
        failed_units: Failed or fenced units without an accepted result.
        running_units: Unsettled admitted units remaining in a running step.
        dispatched_units: Best-effort count of unsettled units with active
            provider dispatch receipts.
        active_progress: Bounded diagnostic heartbeats for active units (max 5).
        active_progress_omitted: Count of active-unit heartbeats omitted by cap.
        cache_reuse: Units reused, and units run for each reason. Null while a
            step runs, for a whole-step reuse (disposition ``cache_hit`` says
            everything was reused) and when no lookup was reached.
    """

    step_number: int
    step_name: str
    status: StepStatus
    produced: str
    duration: str
    skip_reason: str | None = None
    step_run_id: str | None = None
    cancellation_status: CancellationStatus | None = None
    ownership_resolved: bool = False
    started_at: str | None = None
    elapsed_seconds: float | None = None
    total_units: int | None = None
    accepted_units: int | None = None
    reused_units: int | None = None
    failed_units: int | None = None
    running_units: int | None = None
    dispatched_units: int | None = None
    active_progress: list[ActiveUnitProgress] = Field(default_factory=list)
    active_progress_omitted: int = 0
    cache_reuse: CacheReuse | None = None


class RunStatus(BaseModel):
    """Run rollup plus each step's current lifecycle status.

    Attributes:
        pipeline_run_id: The run this status describes.
        run_name: Pipeline name recorded for the run, or None for diagnostic
            replays and unknown runs.
        status: Status of the latest authoritative attempt, or None when
            the run is not found.
        has_failures: True when any current step in the run ended in
            ``failed`` or ``partial``.
        step_count: Distinct steps recorded for the run.
        started_at: ISO timestamp of the first pending snapshot, or None.
        ended_at: ISO timestamp of the last terminal snapshot, or None while
            the run is active.
        steps: Per-step current statuses, ordered by step number.
    """

    pipeline_run_id: str
    run_name: str | None = None
    status: StepStatus | None
    has_failures: bool = False
    step_count: int
    started_at: str | None
    ended_at: str | None
    steps: list[RunStepStatus]


def _step_status(
    state: StepState,
    counts: Mapping[str, int],
    *,
    started_at: datetime | None = None,
    now: datetime | None = None,
    ownership_resolved: bool = False,
    total_units: int | None = None,
    accepted_units: int | None = None,
    reused_units: int | None = None,
    failed_units: int | None = None,
    running_units: int | None = None,
    dispatched_units: int | None = None,
    active_progress: list[ActiveUnitProgress] | None = None,
    active_progress_omitted: int = 0,
) -> RunStepStatus:
    """Format authoritative lifecycle, timing, and progress counts for inspection."""
    reuse = state.metadata.get(CACHE_REUSE_KEY)
    raw_skip_reason = state.metadata.get("skip_reason")
    skip_reason = raw_skip_reason if isinstance(raw_skip_reason, str) else None
    produced = "-"
    if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL} and counts:
        produced = ", ".join(
            f"{count} {kind}" for kind, count in sorted(counts.items())
        )
    if state.status in TERMINAL_STEP_STATUSES:
        elapsed_seconds = state.duration_seconds
    elif now is not None and started_at is not None:
        elapsed_seconds = max(0.0, (now - started_at).total_seconds())
    else:
        elapsed_seconds = None
    duration = f"{elapsed_seconds:.1f}s" if elapsed_seconds is not None else "-"
    return RunStepStatus(
        step_number=state.step_number,
        step_name=state.step_name,
        status=state.status,
        produced=produced,
        duration=duration,
        skip_reason=skip_reason,
        step_run_id=state.step_run_id,
        cancellation_status=state.cancellation_status,
        ownership_resolved=ownership_resolved,
        started_at=_iso(started_at),
        elapsed_seconds=round(elapsed_seconds, 3)
        if elapsed_seconds is not None
        else None,
        total_units=total_units,
        accepted_units=accepted_units,
        reused_units=reused_units,
        failed_units=failed_units,
        running_units=running_units,
        dispatched_units=dispatched_units,
        active_progress=list(active_progress) if active_progress else [],
        active_progress_omitted=active_progress_omitted,
        cache_reuse=None if reuse is None else CacheReuse.model_validate(reuse),
    )


def format_step_progress(step: RunStepStatus) -> str:
    """Render a concise one-cell progress summary for table and CLI views."""
    if step.status == StepStatus.PENDING or step.total_units is None:
        return "-"
    if step.status != StepStatus.RUNNING and step.total_units == 0:
        return "-"
    done = (step.accepted_units or 0) + (step.reused_units or 0)
    summary = f"{done}/{step.total_units} units"
    notes: list[str] = []
    if step.reused_units:
        notes.append(f"{step.reused_units} reused")
    if step.failed_units:
        notes.append(f"{step.failed_units} failed")
    if step.ownership_resolved:
        notes.append("resolved")
    if notes:
        summary += f" ({', '.join(notes)})"
    if step.status == StepStatus.RUNNING and step.active_progress:
        primary = step.active_progress[0]
        if primary.current is not None and primary.total is not None:
            heartbeat = f"{primary.phase} {primary.current}/{primary.total}"
        elif primary.current is not None:
            heartbeat = f"{primary.phase} {primary.current}"
        else:
            heartbeat = primary.phase
        summary += f" · {heartbeat}"
    return summary


def run_status(
    delta_root: PublicationExport | str | os.PathLike[str],
    pipeline_run_id: str,
    *,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> RunStatus:
    """Assemble the current status of one pipeline run.

    Accepts a live store root, a ``PublicationExport`` instance, or a path to
    a publication export directory. Each call verifies the current lifecycle,
    control and output count evidence. Only tables needed for that proof are
    opened.

    Args:
        delta_root: Live Delta root path, a ``PublicationExport`` instance, or
            a directory path containing a publication export.
        pipeline_run_id: The run to describe.
        files_root: Managed carrier root. Required for nonlocal/custom storage.
        storage: Storage configuration for cloud backends. Defaults to
            local filesystem.

    Returns:
        A ``RunStatus``; an unknown run yields empty steps and null rollup
        fields (the steps table itself must exist).

    Raises:
        StoreIntegrityError: The store or selected lifecycle evidence is incomplete.
        DeltaError: The Delta reader cannot decode a table's transaction log.
    """
    from fsspec.implementations.local import LocalFileSystem

    from artisan.orchestration.engine.publication_runs import publication_run_status
    from artisan.orchestration.engine.retained_run_status import retained_run_status
    from artisan.storage._retained_publication import PublicationExport
    from artisan.storage.io.retained_store import (
        bind_configured_store,
        require_local_storage,
    )
    from artisan.storage.publication import is_publication_export

    if isinstance(delta_root, PublicationExport):
        return publication_run_status(delta_root, pipeline_run_id)
    root = os.fspath(delta_root)
    require_local_storage(
        storage,
        roots=(root,) if files_root is None else (root, str(files_root)),
    )
    if is_publication_export(root):
        local_path = Path(LocalFileSystem._strip_protocol(root))
        return publication_run_status(PublicationExport(local_path), pipeline_run_id)
    return retained_run_status(
        bind_configured_store(root, files_root=files_root, storage=storage),
        pipeline_run_id,
    )


def resolve_step_number(
    delta_root: str,
    pipeline_run_id: str,
    step_name: str,
    *,
    files_root: str | None = None,
    storage_options: dict[str, str] | None = None,
    fs: AbstractFileSystem | None = None,
) -> int | None:
    """Resolve a step name to its number within a run via the steps table.

    Args:
        delta_root: Root path for Delta Lake tables.
        pipeline_run_id: The run the step belongs to.
        step_name: The step name to resolve.
        files_root: Managed carrier root. Required for nonlocal/custom storage.
        storage_options: Delta-rs storage options for cloud backends.
        fs: Filesystem for existence checks. Local if None.

    Returns:
        The highest current position with this name, or None when no step matches.

    Raises:
        IncompatibleStoreError: If the store manifest or schema is unsupported.
    """
    from artisan.orchestration.engine.retained_run_status import (
        resolve_retained_step_number,
    )
    from artisan.storage.io.retained_store import open_configured_store

    return resolve_retained_step_number(
        open_configured_store(
            delta_root, files_root=files_root, storage_options=storage_options, fs=fs
        ),
        pipeline_run_id,
        step_name,
    )


def _iso(value: date | datetime | None) -> str | None:
    """Return a timestamp's ISO string, or None."""
    return value.isoformat() if value is not None else None


__all__ = [
    "ActiveUnitProgress",
    "RunStatus",
    "RunStepStatus",
    "format_step_progress",
    "resolve_step_number",
    "run_status",
]
