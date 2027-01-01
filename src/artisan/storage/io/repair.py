"""Inspect stores and optionally adopt complete staged results for interrupted steps."""

from __future__ import annotations

import os
from contextlib import closing

from fsspec import AbstractFileSystem
from fsspec.utils import get_protocol

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.pipeline_recovery import recover_pipeline_results
from artisan.schemas.artifact.external import validate_persistable_uri
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepStatus,
)
from artisan.storage.core.step_history import read_step_history
from artisan.storage.core.table_schemas import require_registered_tables
from artisan.storage.io.abandon import AbandonStepResult, abandon_unfinished_step
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    read_all_ownership_resolutions,
)
from artisan.storage.io.repair_report import (
    RepairClassification,
    RepairItem,
    RepairReport,
)
from artisan.storage.io.retained_commit import GCReport, RetainedCommitter
from artisan.storage.io.retained_store import open_configured_store
from artisan.storage.io.seal_adoption import (
    discover_step_done_markers,
    summarize_step_units,
)

__all__ = [
    "AbandonStepResult",
    "GCReport",
    "RepairReport",
    "abandon_unfinished_step",
    "gc_store",
    "inspect_retained_store",
    "repair_store",
]


def inspect_retained_store(
    committer: RetainedCommitter, *, staging_root: str | None = None
) -> RepairReport:
    """Inspect a store for unfinished steps, unknown ownership, and staged done.json."""
    require_registered_tables(committer._discover_content_tables())
    _, attempts = read_step_history(committer)
    resolutions = read_all_ownership_resolutions(committer.delta_root, committer.fs)
    items: list[RepairItem] = []
    for state in attempts:
        if state.status not in TERMINAL_STEP_STATUSES:
            summary = summarize_step_units(committer, state)
            detail = (
                f"Step {state.step_number} '{state.step_name}' ({state.step_run_id}) "
                f"is {state.status.value} ({len(summary.settled_indices)}/"
                f"{summary.total_units} settled)"
            )
            classification: RepairClassification = "incomplete"
            if (
                state.status == StepStatus.RUNNING
                and state.cancellation_status is None
                and staging_root is not None
            ):
                valid, refused = discover_step_done_markers(
                    staging_root,
                    pipeline_run_id=state.pipeline_run_id,
                    step_run_id=state.step_run_id,
                    fs=committer.fs,
                )
                if refused:
                    classification = "corrupt"
                    detail = f"{detail}; invalid staged markers: {'; '.join(refused)}"
                elif summary.unsettled_indices and {
                    m.unit_index for _, m in valid
                } >= set(summary.unsettled_indices):
                    classification = "recoverable"
                    detail = f"{detail}; all remaining units have valid done.json"
            items.append(
                RepairItem(
                    evidence_id=state.step_run_id,
                    classification=classification,
                    detail=detail,
                )
            )
        elif (
            state.cancellation_status == CancellationStatus.UNKNOWN
            and not is_valid_ownership_resolution(
                resolutions.get(state.step_run_id), state
            )
        ):
            items.append(
                RepairItem(
                    evidence_id=state.step_run_id,
                    classification="unknown_owner",
                    detail=(
                        f"Step {state.step_number} '{state.step_name}' has unresolved "
                        "unknown cancellation ownership"
                    ),
                )
            )
    return RepairReport(items=tuple(items))


def repair_store(
    *,
    delta_root: str | os.PathLike[str],
    staging_root: str | os.PathLike[str],
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None = None,
    apply: bool = False,
    preserve_staging: bool = False,
    files_root: str | os.PathLike[str] | None = None,
) -> RepairReport:
    """Report store state or adopt complete staged done.json units for interrupted runs."""
    delta_root = os.fspath(delta_root)
    staging_root = os.fspath(staging_root)
    files_root = None if files_root is None else os.fspath(files_root)
    validate_persistable_uri(staging_root)
    protocols = fs.protocol
    protocols = (protocols,) if isinstance(protocols, str) else protocols
    if not staging_root.strip() or get_protocol(staging_root) not in protocols:
        msg = "Repair staging root must use the configured storage backend"
        raise ValueError(msg)
    committer = open_configured_store(
        delta_root,
        files_root=files_root,
        fs=fs,
        storage_options=storage_options,
        writer="a store repair" if apply else None,
    )
    if not apply:
        return inspect_retained_store(committer, staging_root=staging_root)
    with closing(committer):
        report = inspect_retained_store(committer, staging_root=staging_root)
        if report.blocking:
            details = "; ".join(
                f"{item.evidence_id}: {item.detail}" for item in report.blocking_items
            )
            msg = f"Store has blocking findings; refusing repair: {details}"
            raise StoreIntegrityError(msg)
        _, attempts = read_step_history(committer)
        unfinished_runs = sorted(
            {
                state.pipeline_run_id
                for state in attempts
                if state.status == StepStatus.RUNNING
                and state.cancellation_status is None
            }
        )
        for run_id in unfinished_runs:
            recover_pipeline_results(
                committer,
                pipeline_run_id=run_id,
                staging_root=staging_root,
                preserve_staging=preserve_staging,
            )
        after = inspect_retained_store(committer, staging_root=staging_root)
        return RepairReport(items=after.items)


def gc_store(
    *,
    delta_root: str | os.PathLike[str],
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None = None,
    files_root: str | os.PathLike[str] | None = None,
    vacuum: bool = False,
    dry_run: bool = False,
) -> GCReport:
    """Garbage-collect orphaned provenance rows, artifact rows, and carrier files.

    Args:
        delta_root: Root URI/path of the store's Delta tables.
        fs: Filesystem implementation for the store.
        storage_options: Optional Delta-rs storage options.
        files_root: Optional managed carrier root.
        vacuum: When True and ``dry_run`` is False, vacuum Delta tables after
            rewriting them.
        dry_run: When True, preview exact ``GCReport`` counts without acquiring
            a writer lock, modifying Delta tables, or deleting files.

    Returns:
        ``GCReport`` detailing removed (or eligible) rows and files.
    """
    committer = open_configured_store(
        os.fspath(delta_root),
        files_root=None if files_root is None else os.fspath(files_root),
        fs=fs,
        storage_options=storage_options,
        writer=None if dry_run else "store garbage collection",
    )
    with closing(committer):
        return committer.gc(vacuum=vacuum, dry_run=dry_run)
