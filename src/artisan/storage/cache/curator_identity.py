"""Curator reuse identity independent of fresh step and query-view ownership."""

from __future__ import annotations

import json
from typing import Any, TypeGuard

from artisan.schemas.execution.curator_admission import CuratorAdmission
from artisan.schemas.execution.curator_cache import CuratorCacheProof
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest


def curator_cache_key(admission: CuratorAdmission) -> str | None:
    """Bind trusted resolved science/software and exact ordered source membership.

    The definition stamp must include effective parameters before redaction.
    Persisted parameter text is inspection data, not a substitute for that stamp.
    """
    if admission.definition_digest is None or admission.software_digest is None:
        return None
    return _digest(b"artisan.curator-cache\0", _descriptor(admission))


def curator_content_key(admission: CuratorAdmission) -> str:
    """Return the cache key without the executions that produced the inputs."""
    descriptor = _descriptor(admission)
    for role in descriptor["inputs"]:
        for member in role["members"]:
            del member["producers"]
    return _digest(b"artisan.curator-content\0", descriptor)


def _digest(domain: bytes, descriptor: dict[str, Any]) -> str:
    return compute_content_digest(domain + canonical_json_bytes(descriptor))


def _descriptor(admission: CuratorAdmission) -> dict[str, Any]:
    inputs = [
        {
            "role": role.role,
            "members": [
                {
                    "artifact_id": member.artifact_id,
                    "artifact_type": member.artifact_type,
                    "producers": sorted(
                        (item.model_dump(mode="json") for item in member.producers),
                        key=canonical_json_bytes,
                    ),
                }
                for member in role.members
            ],
        }
        for role in admission.inputs
    ]
    return {
        "definition": admission.definition_digest,
        "software": admission.software_digest,
        "software_cacheable": admission.software_cacheable,
        "operation": admission.operation_name,
        "version": admission.operation_version,
        "cacheable": admission.cacheable,
        "inputs": inputs,
        "associations": [
            item.model_dump(mode="json") for item in admission.associations
        ],
        "output_roles": json.loads(admission.record.output_roles_json),
        "output_types": json.loads(admission.record.output_types_json),
    }


def curator_cache_eligible(admission: CuratorAdmission) -> bool:
    """Require ordinary execution and intrinsic and software cacheability."""
    return (
        admission.cacheable
        and admission.software_cacheable
        and admission.record.replay_of_execution_run_id is None
    )


def reusable_curator_cache_key(admission: CuratorAdmission) -> str | None:
    """Qualify an admission for reuse and return its exact cache key."""
    return curator_cache_key(admission) if curator_cache_eligible(admission) else None


def reusable_curator_proof(
    proof: CuratorCacheProof | None, key: str | None
) -> TypeGuard[CuratorCacheProof]:
    """Check the reusable proof fields available before loading its source."""
    return (
        key is not None
        and proof is not None
        and not proof.ineligible_reasons
        and proof.cache_key == key
    )


def curator_proof_binds_admission(
    proof: CuratorCacheProof, admission: CuratorAdmission
) -> bool:
    """Compare immutable source identity without loading source query effects."""
    return (
        proof.snapshot_digest == admission.view.digest
        and proof.definition_digest == admission.definition_digest
        and proof.software_digest == admission.software_digest
        and proof.cache_key == curator_cache_key(admission)
    )
