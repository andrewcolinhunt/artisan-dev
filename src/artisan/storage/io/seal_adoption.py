"""Discover and adopt verified sealed deliveries for interrupted steps."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from fsspec import AbstractFileSystem
from pydantic import ValidationError

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    SealedDelivery,
)
from artisan.schemas.execution.retained_result import StagedResultManifest
from artisan.schemas.execution.step_admission import StepAdmission
from artisan.storage.io.assignment_journal import AssignmentState
from artisan.storage.io.retained_commit import RetainedCommitter, acceptance_groups
from artisan.storage.io.retained_seal import (
    RETAINED_SEAL_FILENAME,
    normalize_local_staging_root,
    validate_staged_delivery_location,
)
from artisan.storage.io.step_infrastructure_error import (
    read_step_infrastructure_error,
)
from artisan.storage.io.step_result_plan import StepUnitFailure, validate_unit_admission
from artisan.utils.hashing import compute_content_digest
from artisan.utils.path import uri_join


@dataclass(frozen=True)
class DiscoveredSeal:
    """One seal candidate discovered directly under a staging root."""

    seal_uri: str
    receipt: SealedDelivery | None = None
    error: str | None = None
    step_run_id: str | None = None
    unit_index: int | None = None


@dataclass(frozen=True)
class StagingSealIndex:
    """One-level scan of staged seals indexed by admitted attempt."""

    staging_root: Path
    by_attempt: Mapping[AssignmentAttempt, tuple[DiscoveredSeal, ...]]
    invalid_by_step: Mapping[str, tuple[DiscoveredSeal, ...]]
    unreadable: tuple[DiscoveredSeal, ...]


@dataclass(frozen=True)
class StepUnitSummary:
    """Journal-derived status for every unit in a step admission."""

    states: Mapping[AssignmentIdentity, AssignmentState]
    preserved_units: int
    failures: Mapping[int, StepUnitFailure]
    unsettled_units: tuple[int, ...]
    unit_infrastructure_error: str | None
    has_step_cancel: bool
    is_whole_step_reuse: bool


@dataclass(frozen=True)
class SealAdoptionResult:
    """Outcome of adopting verified seals for one step admission."""

    adopted_units: int = 0
    refused_seals: tuple[str, ...] = ()
    skipped_step_cancel: bool = False
    skipped_whole_step_reuse: bool = False


def scan_staging_seals(
    staging_root: str, *, fs: AbstractFileSystem
) -> StagingSealIndex:
    """Scan one level of ``staging_root`` and index seals by admitted attempt.

    Seals are matched by ``manifest.completion.delivery.attempt`` before
    checking folder names or symlinks so a seal copied into a second folder is
    reported as a duplicate rather than ignored.
    """
    normalized = normalize_local_staging_root(staging_root, fs)
    if not normalized.is_dir():
        return StagingSealIndex(
            staging_root=normalized,
            by_attempt=MappingProxyType({}),
            invalid_by_step=MappingProxyType({}),
            unreadable=(),
        )
    by_attempt: dict[AssignmentAttempt, list[DiscoveredSeal]] = {}
    invalid_by_step: dict[str, list[DiscoveredSeal]] = {}
    unreadable: list[DiscoveredSeal] = []
    with os.scandir(normalized) as entries:
        ordered = sorted(entries, key=lambda item: item.name)
    for entry in ordered:
        try:
            is_dir = entry.is_dir(follow_symlinks=True)
        except OSError:
            is_dir = False
        if not is_dir:
            continue
        seal_path = Path(entry.path) / RETAINED_SEAL_FILENAME
        if not os.path.lexists(seal_path):
            continue
        seal_uri = uri_join(str(normalized), entry.name, RETAINED_SEAL_FILENAME)
        try:
            encoded = seal_path.read_bytes()
        except OSError as error:
            unreadable.append(
                DiscoveredSeal(
                    seal_uri=seal_uri,
                    error=str(error) or type(error).__name__,
                )
            )
            continue
        try:
            manifest = StagedResultManifest.model_validate_json(encoded)
        except (ValidationError, ValueError) as error:
            step_run_id, unit_index = _extract_seal_owner(encoded)
            detail = f"invalid seal manifest: {error}"
            discovered = DiscoveredSeal(
                seal_uri=seal_uri,
                error=detail,
                step_run_id=step_run_id,
                unit_index=unit_index,
            )
            if step_run_id is not None:
                invalid_by_step.setdefault(step_run_id, []).append(discovered)
            else:
                unreadable.append(discovered)
            continue
        delivery = manifest.completion.delivery
        receipt = SealedDelivery(
            delivery=delivery,
            seal_uri=seal_uri,
            seal_digest=compute_content_digest(encoded),
        )
        assignment = delivery.attempt.assignment
        by_attempt.setdefault(delivery.attempt, []).append(
            DiscoveredSeal(
                seal_uri=seal_uri,
                receipt=receipt,
                step_run_id=assignment.step_run_id,
                unit_index=assignment.unit_index,
            )
        )
    return StagingSealIndex(
        staging_root=normalized,
        by_attempt=MappingProxyType(
            {attempt: tuple(seals) for attempt, seals in by_attempt.items()}
        ),
        invalid_by_step=MappingProxyType(
            {step_id: tuple(seals) for step_id, seals in invalid_by_step.items()}
        ),
        unreadable=tuple(unreadable),
    )


def summarize_step_units(
    committer: RetainedCommitter, admission: StepAdmission
) -> StepUnitSummary:
    """Classify each admitted unit from the journal, preferring winners over fences.

    A unit that recorded a winner or cache reuse before a later fence remains
    settled rather than failing.
    """
    assignments = tuple(item.attempt.assignment for item in admission.assignments)
    raw_states = committer.journal.states(assignments)
    validated: dict[AssignmentIdentity, AssignmentState] = {}
    preserved = 0
    failures: dict[int, StepUnitFailure] = {}
    unsettled: list[int] = []
    unit_infra: str | None = None
    has_step_cancel = False
    is_whole_step_reuse = False

    for index, initial in enumerate(admission.assignments):
        identity = initial.attempt.assignment
        state = raw_states[identity]
        if state is None:
            msg = f"Step admission unit {index} is missing from the assignment journal"
            raise StoreIntegrityError(msg)
        current_ref = AdmissionReference(
            attempt=state.attempt, record_digest=state.admission_digest
        )
        validate_unit_admission(initial, current_ref)
        validated[identity] = state
        if state.cancelled and state.cancel_kind == "step_cancel":
            has_step_cancel = True
        if state.cancelled and state.cancel_kind == "whole_step_reuse":
            is_whole_step_reuse = True
        if state.winner is not None or state.reuse is not None:
            preserved += 1
        elif state.cancelled:
            if state.cancel_kind != "whole_step_reuse":
                reason = state.cancel_reason
                if reason is None:
                    msg = f"Cancelled unit {index} is missing its cancellation reason"
                    raise StoreIntegrityError(msg)
                failures[index] = StepUnitFailure(
                    error=reason,
                    failed_delivery=state.failed_delivery,
                )
                if state.cancel_kind == "infrastructure" and unit_infra is None:
                    unit_infra = reason
        else:
            unsettled.append(index)

    return StepUnitSummary(
        states=MappingProxyType(validated),
        preserved_units=preserved,
        failures=MappingProxyType(failures),
        unsettled_units=tuple(unsettled),
        unit_infrastructure_error=unit_infra,
        has_step_cancel=has_step_cancel,
        is_whole_step_reuse=is_whole_step_reuse,
    )


def reconstruct_infrastructure_error(
    committer: RetainedCommitter,
    step_run_id: str,
    summary: StepUnitSummary,
) -> str | None:
    """Return the durable step-level or unit-level infrastructure error, if any."""
    recorded = read_step_infrastructure_error(
        committer.delta_root, step_run_id, committer.fs
    )
    if recorded is not None:
        return recorded.error
    return summary.unit_infrastructure_error


def adopt_step_seals(
    committer: RetainedCommitter,
    admission: StepAdmission,
    staging_root: str,
    *,
    preserve_staging: bool = False,
    seal_index: StagingSealIndex | None = None,
) -> SealAdoptionResult:
    """Verify and commit staged seals for unsettled units of ``admission``.

    Refuses adoption unless ``committer`` holds the OS writer lock. Clears
    cached committer and journal proofs before inspecting unit states. Valid
    candidates commit through ``accept_group()`` in ``acceptance_groups()``
    batches; invalid or duplicate seals are returned in ``refused_seals``.
    """
    if not committer.holds_writer_lock:
        return SealAdoptionResult()
    committer.clear_cached_proofs()
    summary = summarize_step_units(committer, admission)
    if summary.has_step_cancel:
        return SealAdoptionResult(skipped_step_cancel=True)
    if summary.is_whole_step_reuse:
        return SealAdoptionResult(skipped_whole_step_reuse=True)
    if not summary.unsettled_units:
        return SealAdoptionResult()

    index = (
        scan_staging_seals(staging_root, fs=committer.fs)
        if seal_index is None
        else seal_index
    )
    unsettled_set = set(summary.unsettled_units)
    refused: list[str] = []
    blocked_units: set[int] = set()

    for bad in index.invalid_by_step.get(admission.step_run_id, ()):
        if bad.unit_index is None:
            refused.append(f"{bad.seal_uri}: {bad.error}")
            blocked_units.update(unsettled_set)
        elif bad.unit_index in unsettled_set:
            refused.append(f"{bad.seal_uri}: {bad.error}")
            blocked_units.add(bad.unit_index)
    unmatched_unsettled = any(
        not index.by_attempt.get(
            summary.states[admission.assignments[unit_index].attempt.assignment].attempt
        )
        for unit_index in summary.unsettled_units
    )
    if unmatched_unsettled:
        for bad in index.unreadable:
            refused.append(f"{bad.seal_uri}: {bad.error}")

    candidates: list[SealedDelivery] = []
    for unit_index in summary.unsettled_units:
        identity = admission.assignments[unit_index].attempt.assignment
        attempt = summary.states[identity].attempt
        matches = index.by_attempt.get(attempt, ())
        if unit_index in blocked_units:
            for match in matches:
                refused.append(
                    f"Conflicting seal for unit {unit_index}: {match.seal_uri}"
                )
            continue
        if not matches:
            continue
        if len(matches) > 1:
            for match in matches:
                refused.append(
                    f"Duplicate seal for unit {unit_index}: {match.seal_uri}"
                )
            continue
        match = matches[0]
        assert match.receipt is not None
        try:
            validate_staged_delivery_location(match.receipt, index.staging_root)
        except ValueError as error:
            refused.append(f"{match.seal_uri}: {error}")
            continue
        candidates.append(match.receipt)

    adopted = 0
    for group in acceptance_groups(
        candidates, delta_root=committer.delta_root, fs=committer.fs
    ):
        outcomes = committer.accept_group(group, preserve_staging=preserve_staging)
        for receipt, outcome in zip(group, outcomes, strict=True):
            if isinstance(outcome, Exception):
                refused.append(f"{receipt.seal_uri}: {outcome}")
            else:
                adopted += 1

    return SealAdoptionResult(
        adopted_units=adopted,
        refused_seals=tuple(refused),
    )


def _extract_seal_owner(encoded: bytes) -> tuple[str | None, int | None]:
    """Best-effort extraction of step and unit identity from a malformed seal."""
    try:
        parsed = json.loads(encoded.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None, None
    if not isinstance(parsed, dict):
        return None, None
    completion = parsed.get("completion")
    if not isinstance(completion, dict):
        return None, None
    delivery = completion.get("delivery")
    if not isinstance(delivery, dict):
        return None, None
    attempt = delivery.get("attempt")
    if not isinstance(attempt, dict):
        return None, None
    assignment = attempt.get("assignment")
    if not isinstance(assignment, dict):
        return None, None
    step_run_id = assignment.get("step_run_id")
    unit_index = assignment.get("unit_index")
    valid_step = (
        step_run_id
        if isinstance(step_run_id, str)
        and len(step_run_id) == 32
        and all(ch in "0123456789abcdef" for ch in step_run_id)
        else None
    )
    valid_unit = unit_index if type(unit_index) is int and unit_index >= 0 else None
    return valid_step, valid_unit
