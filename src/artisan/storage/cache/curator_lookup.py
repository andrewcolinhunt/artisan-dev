"""Verify completed curator sources against current admitted logical-view reads."""

from __future__ import annotations

from dataclasses import dataclass

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.cache_reuse import MissReason
from artisan.schemas.execution.curator_admission import (
    CuratorAdmission,
    CuratorAdmissionReference,
)
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.cache.curator_identity import (
    curator_content_key,
    reusable_curator_cache_key,
    reusable_curator_proof,
)
from artisan.storage.cache.curator_reuse_proof import curator_source_matches
from artisan.storage.core.curator_reader import AcceptedCuratorResult, CuratorReader
from artisan.storage.core.curator_view import CuratorView
from artisan.storage.io.curator_admission import read_curator_admission
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.curator_reuse_plan import CuratorReuseSource


@dataclass(frozen=True)
class CuratorMiss:
    """Why an eligible curator step found nothing to reuse."""

    reason: MissReason
    recomputed_inputs: tuple[str, ...] = ()


@dataclass(frozen=True)
class CuratorCacheHit:
    """Verified reuse source; current-step publication remains controller-owned."""

    admission: CuratorAdmissionReference
    cache_key: str
    source: AcceptedCuratorResult


def lookup_curator(
    admission: CuratorAdmissionReference,
    *,
    reader: CuratorReader,
) -> CuratorCacheHit | CuratorMiss:
    """Reuse only exact completed ordinary results with qualified observed reads.

    Call this for a cache-eligible admission only; a miss says what differs.
    """
    committer = reader.committer
    current = read_curator_admission(
        admission, delta_root=committer.delta_root, fs=committer.fs
    )
    key = reusable_curator_cache_key(current)
    if key is None:
        return CuratorMiss(MissReason.NO_MATCH)
    view = CuratorView(committer, current.view)
    reads_changed = False
    other_origin: list[CuratorCommitPlan] = []
    for row in committer._controls().sort("logical_commit_id").iter_rows(named=True):
        if row["state"] != "complete":
            continue
        candidate = committer._control_plan(row)
        if not isinstance(candidate, CuratorCommitPlan):
            continue
        accepted = _matching_source(candidate, current, view, reader, cache_key=key)
        if accepted is not None:
            return CuratorCacheHit(admission, key, accepted)
        proof = candidate.cache_proof
        if proof is None or candidate.step_run_id == current.record.step_run_id:
            continue
        if reusable_curator_proof(proof, key):
            # Only the reads it observed can still separate this candidate.
            reads_changed = True
        elif (proof.definition_digest, proof.software_digest) == (
            current.definition_digest,
            current.software_digest,
        ):
            other_origin.append(candidate)
    if reads_changed:
        return CuratorMiss(MissReason.STORE_READS_CHANGED)
    return _explain_origin(current, other_origin, reader)


def _explain_origin(
    current: CuratorAdmission,
    candidates: list[CuratorCommitPlan],
    reader: CuratorReader,
) -> CuratorMiss:
    """Look for an earlier result whose equal inputs came from other executions."""
    committer = reader.committer
    content_key = curator_content_key(current) if candidates else None
    for candidate in candidates:
        source = read_curator_admission(
            candidate.admission, delta_root=committer.delta_root, fs=committer.fs
        )
        if curator_content_key(source) != content_key:
            continue
        roles = tuple(
            role.role
            for role, earlier in zip(current.inputs, source.inputs, strict=True)
            if [set(item.producers) for item in role.members]
            != [set(item.producers) for item in earlier.members]
        )
        if roles:
            return CuratorMiss(MissReason.INPUTS_RECOMPUTED, roles)
    return CuratorMiss(MissReason.NO_MATCH)


def validate_curator_reuse_source(
    admission: CuratorAdmissionReference,
    source: CuratorReuseSource,
    *,
    reader: CuratorReader,
) -> AcceptedCuratorResult:
    """Revalidate an exact selected source without trusting a prior lookup object."""
    committer = reader.committer
    current = read_curator_admission(
        admission, delta_root=committer.delta_root, fs=committer.fs
    )
    plan = reader.metadata(source.step_run_id, source.plan_digest)
    execution = plan.table(TablePath.EXECUTIONS.value)
    if (
        not isinstance(plan, CuratorCommitPlan)
        or execution is None
        or execution.row_keys != ((source.execution_run_id,),)
    ):
        msg = "Curator reuse source must name its original executed completion"
        raise StoreIntegrityError(msg)
    accepted = _matching_source(
        plan,
        current,
        CuratorView(committer, current.view),
        reader,
        cache_key=reusable_curator_cache_key(current),
    )
    if accepted is None:
        msg = "Curator reuse source is not eligible for this exact current admission"
        raise StoreIntegrityError(msg)
    return accepted


def _matching_source(
    candidate: CuratorCommitPlan,
    current: CuratorAdmission,
    view: CuratorView,
    reader: CuratorReader,
    *,
    cache_key: str | None,
) -> AcceptedCuratorResult | None:
    proof = candidate.cache_proof
    if (
        candidate.step_run_id == current.record.step_run_id
        or not reusable_curator_proof(proof, cache_key)
    ):
        return None
    committer = reader.committer
    source = read_curator_admission(
        candidate.admission, delta_root=committer.delta_root, fs=committer.fs
    )
    if not curator_source_matches(current, source, proof, view, cache_key=cache_key):
        return None
    accepted = reader.read_result(candidate.step_run_id, candidate.plan_digest)
    return accepted if accepted.result.status == StepStatus.SUCCEEDED else None
