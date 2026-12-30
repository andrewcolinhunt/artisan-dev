"""Same-pipeline staged done.json discovery and bottom-up adoption."""

from __future__ import annotations

import os
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

import polars as pl
from fsspec import AbstractFileSystem
from pydantic import ValidationError

from artisan.errors import StoreIntegrityError
from artisan.execution.recording.retained_replay import publish_replay_configuration
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.retained_replay import RetainedReplayConfiguration
from artisan.schemas.execution.retained_result import UnitDoneMarker
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.io.admission import admission_directory
from artisan.storage.io.retained_commit import (
    FailedUnitCommit,
    RetainedCommitter,
    StagedUnitCommit,
)
from artisan.storage.io.retained_seal import (
    DONE_FILENAME,
    normalize_local_staging_root,
)
from artisan.storage.io.step_infrastructure_error import (
    read_step_infrastructure_error,
)


@dataclass(frozen=True)
class StepUnitCounts:
    """Settled and unsettled unit status for one step attempt in orchestration/units."""

    total_units: int
    settled_indices: frozenset[int]
    completed_count: int
    reused_count: int
    failed_count: int
    cancelled_count: int
    unsettled_indices: tuple[int, ...]
    errors_by_index: dict[int, str]


@dataclass(frozen=True)
class AdoptionOutcome:
    """Result of scanning and committing staged done.json files for one step."""

    adopted_units: int = 0
    refused_markers: tuple[str, ...] = ()


def summarize_step_units(
    committer: RetainedCommitter, state: StepState
) -> StepUnitCounts:
    """Read orchestration/units for one step attempt and summarize settlement."""
    total = state.total_units if state.total_units is not None else 0
    rows = (
        committer.scan_table(TablePath.UNITS)
        .filter(pl.col("step_run_id") == state.step_run_id)
        .collect()
    )
    settled: set[int] = set()
    completed = 0
    reused = 0
    failed = 0
    cancelled = 0
    errors: dict[int, str] = {}
    for row in rows.iter_rows(named=True):
        idx = int(row["unit_index"])
        settled.add(idx)
        status = row["status"]
        if status == "completed":
            completed += 1
        elif status == "reused":
            reused += 1
        elif status == "failed":
            failed += 1
            if row["error"]:
                errors[idx] = str(row["error"])
        elif status == "cancelled":
            cancelled += 1
            if row["error"]:
                errors[idx] = str(row["error"])
    if total == 0 and settled:
        total = max(settled) + 1
    unsettled = tuple(i for i in range(total) if i not in settled)
    return StepUnitCounts(
        total_units=total,
        settled_indices=frozenset(settled),
        completed_count=completed,
        reused_count=reused,
        failed_count=failed,
        cancelled_count=cancelled,
        unsettled_indices=unsettled,
        errors_by_index=errors,
    )


def discover_step_done_markers(
    staging_root: str,
    *,
    pipeline_run_id: str,
    step_run_id: str,
    fs: AbstractFileSystem,
) -> tuple[list[tuple[Path, UnitDoneMarker]], list[str]]:
    """Scan staging_root/<pipeline_run_id>/<step_run_id>/unit_*/done.json only.

    Ignores folders without done.json and never reads other pipelines' staging
    directories. Returns ``(valid_markers, refused_descriptions)``.
    """
    normalized = normalize_local_staging_root(staging_root, fs)
    step_dir = normalized / pipeline_run_id / step_run_id
    if not step_dir.is_dir() or step_dir.is_symlink():
        return [], []
    valid: list[tuple[Path, UnitDoneMarker]] = []
    refused: list[str] = []
    with os.scandir(step_dir) as entries:
        ordered = sorted(entries, key=lambda e: e.name)
    for entry in ordered:
        if not entry.name.startswith("unit_"):
            continue
        suffix = entry.name.removeprefix("unit_")
        if not suffix.isdigit():
            continue
        unit_idx = int(suffix)
        unit_dir = Path(entry.path)
        if unit_dir.is_symlink() or not unit_dir.is_dir():
            continue
        done_path = unit_dir / DONE_FILENAME
        if not os.path.lexists(done_path):
            continue
        if done_path.is_symlink():
            refused.append(f"{done_path}: symlinked done.json")
            continue
        try:
            marker = UnitDoneMarker.model_validate_json(done_path.read_bytes())
        except (OSError, ValidationError, ValueError) as exc:
            refused.append(f"{done_path}: invalid done.json ({exc})")
            continue
        if (
            marker.pipeline_run_id != pipeline_run_id
            or marker.step_run_id != step_run_id
            or marker.unit_index != unit_idx
        ):
            refused.append(f"{done_path}: marker ownership mismatches directory")
            continue
        valid.append((done_path, marker))
    return valid, refused


def adopt_step_staged_units(
    committer: RetainedCommitter,
    state: StepState,
    staging_root: str,
    *,
    preserve_staging: bool = False,
) -> AdoptionOutcome:
    """Adopt complete staged done.json results strictly from this pipeline/step."""
    summary = summarize_step_units(committer, state)
    if not summary.unsettled_indices:
        return AdoptionOutcome()
    valid, refused = discover_step_done_markers(
        staging_root,
        pipeline_run_id=state.pipeline_run_id,
        step_run_id=state.step_run_id,
        fs=committer.fs,
    )
    unsettled = set(summary.unsettled_indices)
    completed_batch: list[StagedUnitCommit] = []
    failed_batch: list[FailedUnitCommit] = []
    for done_path, marker in valid:
        if marker.unit_index not in unsettled:
            continue
        if marker.step_number != state.step_number:
            refused.append(f"{done_path}: step_number mismatch")
            continue
        if marker.status == "completed":
            normalized_root = normalize_local_staging_root(staging_root, committer.fs)
            candidate_input = Path(
                admission_directory(normalized_root / "admissions", marker.attempt)
            )
            completed_batch.append(
                StagedUnitCommit(
                    done_uri=str(done_path),
                    marker=marker,
                    input_dir=candidate_input
                    if (candidate_input / "admission.json").is_file()
                    else None,
                )
            )
        else:
            failed_batch.append(
                FailedUnitCommit(
                    unit_id=marker.unit_id,
                    pipeline_run_id=marker.pipeline_run_id,
                    step_run_id=marker.step_run_id,
                    step_number=marker.step_number,
                    unit_index=marker.unit_index,
                    status="failed",
                    match_key=marker.match_key,
                    recipe_digest=marker.recipe_digest,
                    software_digest=marker.software_digest,
                    software_cacheable=marker.software_cacheable,
                    read_beyond_inputs=marker.read_beyond_inputs,
                    input_roles=marker.input_roles,
                    output_roles=marker.output_roles,
                    error=marker.error,
                    replay_of_unit_id=marker.replay_of_unit_id,
                    duration_seconds=marker.duration_seconds,
                )
            )

    adopted = 0
    for item in completed_batch:
        try:
            written = committer.commit_completed_batch(
                [item], preserve_staging=preserve_staging
            )
            adopted += written
            with suppress(Exception):
                publish_replay_configuration(
                    RetainedReplayConfiguration(
                        unit_id=item.marker.unit_id,
                        status="available",
                        required_runtime_keys=item.marker.required_runtime_keys,
                    ),
                    delta_root=committer.delta_root,
                    fs=committer.fs,
                )
        except StoreIntegrityError as exc:
            refused.append(f"{item.done_uri}: {exc}")
    if failed_batch:
        adopted += committer.commit_failed_or_cancelled_units(
            failed_batch, preserve_staging=preserve_staging
        )
    return AdoptionOutcome(adopted_units=adopted, refused_markers=tuple(refused))


def reconstruct_infrastructure_error(
    committer: RetainedCommitter, step_run_id: str
) -> str | None:
    """Read any persisted step-level infrastructure error for ``step_run_id``."""
    record = read_step_infrastructure_error(
        committer.delta_root, step_run_id, committer.fs
    )
    return None if record is None else record.error
