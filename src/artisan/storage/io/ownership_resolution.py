"""Immutable persistence and validation for operator ownership-resolution records."""

from __future__ import annotations

import posixpath

from fsspec import AbstractFileSystem

from artisan.errors import StoreIntegrityError
from artisan.schemas.orchestration.ownership_resolution import (
    MAX_OWNERSHIP_RESOLUTION_BYTES,
    OwnershipResolution,
)
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
)
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.io.publication import publish_immutable_bytes
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join


def ownership_resolution_directory(delta_root: str) -> str:
    """Return the store directory holding immutable ownership-resolution records."""
    return uri_join(delta_root, "_artisan", "ownership-resolutions")


def ownership_resolution_path(delta_root: str, step_run_id: str) -> str:
    """Return the exact immutable path for one step attempt's ownership resolution."""
    return uri_join(ownership_resolution_directory(delta_root), f"{step_run_id}.json")


def publish_ownership_resolution(
    record: OwnershipResolution,
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> None:
    """Publish one immutable canonical ``OwnershipResolution`` record."""
    assert_retained_store(delta_root, fs)
    validated = OwnershipResolution.model_validate(record)
    encoded = canonical_json_bytes(validated.model_dump(mode="json"))
    if len(encoded) > MAX_OWNERSHIP_RESOLUTION_BYTES:
        msg = "Ownership resolution record exceeds its byte limit"
        raise ValueError(msg)
    publish_immutable_bytes(
        fs, ownership_resolution_path(delta_root, validated.step_run_id), encoded
    )


def read_ownership_resolution(
    delta_root: str,
    step_run_id: str,
    fs: AbstractFileSystem,
) -> OwnershipResolution | None:
    """Read and verify one exact ownership-resolution record, or None if absent."""
    assert_retained_store(delta_root, fs)
    path = ownership_resolution_path(delta_root, step_run_id)
    if not fs.exists(path):
        return None
    return _read_verified_file(fs, path, expected_step_run_id=step_run_id)


def read_all_ownership_resolutions(
    delta_root: str,
    fs: AbstractFileSystem,
) -> dict[str, OwnershipResolution]:
    """Read and validate every ownership-resolution record in the store."""
    assert_retained_store(delta_root, fs)
    directory = ownership_resolution_directory(delta_root)
    if not fs.exists(directory):
        return {}
    records: dict[str, OwnershipResolution] = {}
    for path in sorted(fs.glob(uri_join(directory, "*.json"))):
        filename = posixpath.basename(path)
        if not filename.endswith(".json"):
            continue
        step_run_id = filename.removesuffix(".json")
        record = _read_verified_file(fs, path, expected_step_run_id=step_run_id)
        records[step_run_id] = record
    return records


def is_valid_ownership_resolution(
    record: OwnershipResolution | None,
    state: StepState,
) -> bool:
    """Return whether ``record`` validly resolves ``state``'s unknown cancellation."""
    if record is None:
        return False
    return (
        record.step_run_id == state.step_run_id
        and record.pipeline_run_id == state.pipeline_run_id
        and state.status in TERMINAL_STEP_STATUSES
        and state.cancellation_status == CancellationStatus.UNKNOWN
        and record.prior_cancellation_status == CancellationStatus.UNKNOWN
    )


def _read_verified_file(
    fs: AbstractFileSystem,
    path: str,
    *,
    expected_step_run_id: str,
) -> OwnershipResolution:
    with fs.open(path, "rb", cache_type="none") as stream:
        encoded = stream.read(MAX_OWNERSHIP_RESOLUTION_BYTES + 1)
    if len(encoded) > MAX_OWNERSHIP_RESOLUTION_BYTES:
        msg = f"Ownership resolution for {expected_step_run_id} exceeds byte limit"
        raise StoreIntegrityError(msg)
    try:
        record = OwnershipResolution.model_validate_json(encoded)
    except ValueError as exc:
        msg = f"Ownership resolution for {expected_step_run_id} is malformed"
        raise StoreIntegrityError(msg) from exc
    if (
        record.step_run_id != expected_step_run_id
        or canonical_json_bytes(record.model_dump(mode="json")) != encoded
    ):
        msg = (
            f"Ownership resolution for {expected_step_run_id} differs from its "
            "expected owner or canonical encoding"
        )
        raise StoreIntegrityError(msg)
    return record
