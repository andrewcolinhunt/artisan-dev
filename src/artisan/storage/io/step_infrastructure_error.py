"""Immutable durable step-level infrastructure errors for crash recovery."""

from __future__ import annotations

import posixpath

from fsspec import AbstractFileSystem
from pydantic import ValidationError

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.step_admission import StepInfrastructureError
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.io.publication import publish_immutable_bytes
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join


def step_infrastructure_error_directory(delta_root: str) -> str:
    """Return the store directory holding step-level infrastructure errors."""
    return uri_join(delta_root, "_artisan", "diagnostics", "step-errors")


def step_infrastructure_error_path(delta_root: str, step_run_id: str) -> str:
    """Return the immutable path for one step attempt's infrastructure error."""
    if len(step_run_id) != 32 or any(
        char not in "0123456789abcdef" for char in step_run_id
    ):
        msg = "Step infrastructure error requires a canonical step identity"
        raise ValueError(msg)
    return uri_join(
        step_infrastructure_error_directory(delta_root), f"{step_run_id}.json"
    )


def publish_step_infrastructure_error(
    step_run_id: str,
    error: str,
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> StepInfrastructureError:
    """Record the first step-level infrastructure error immutably.

    Subsequent calls for the same ``step_run_id`` preserve the original record so
    a secondary failure during cleanup does not overwrite the root cause.
    """
    assert_retained_store(delta_root, fs)
    path = step_infrastructure_error_path(delta_root, step_run_id)
    existing = read_step_infrastructure_error(delta_root, step_run_id, fs)
    if existing is not None:
        return existing
    record = StepInfrastructureError(step_run_id=step_run_id, error=error)
    publish_immutable_bytes(
        fs, path, canonical_json_bytes(record.model_dump(mode="json"))
    )
    return record


def read_step_infrastructure_error(
    delta_root: str, step_run_id: str, fs: AbstractFileSystem
) -> StepInfrastructureError | None:
    """Read and verify one step attempt's recorded infrastructure error, or None."""
    assert_retained_store(delta_root, fs)
    path = step_infrastructure_error_path(delta_root, step_run_id)
    if not fs.exists(path):
        return None
    return _read_verified_file(fs, path, expected_step_run_id=step_run_id)


def read_all_step_infrastructure_errors(
    delta_root: str, fs: AbstractFileSystem
) -> dict[str, StepInfrastructureError]:
    """Read and validate every step-level infrastructure error in the store."""
    assert_retained_store(delta_root, fs)
    directory = step_infrastructure_error_directory(delta_root)
    if not fs.exists(directory):
        return {}
    records: dict[str, StepInfrastructureError] = {}
    for path in sorted(fs.glob(uri_join(directory, "*.json"))):
        filename = posixpath.basename(path)
        if not filename.endswith(".json"):
            continue
        step_run_id = filename.removesuffix(".json")
        records[step_run_id] = _read_verified_file(
            fs, path, expected_step_run_id=step_run_id
        )
    return records


def _read_verified_file(
    fs: AbstractFileSystem,
    path: str,
    *,
    expected_step_run_id: str,
) -> StepInfrastructureError:
    with fs.open(path, "rb", cache_type="none") as stream:
        encoded = stream.read()
    try:
        record = StepInfrastructureError.model_validate_json(encoded)
    except ValidationError as exc:
        msg = f"Step infrastructure error for {expected_step_run_id} is malformed"
        raise StoreIntegrityError(msg) from exc
    if (
        record.step_run_id != expected_step_run_id
        or canonical_json_bytes(record.model_dump(mode="json")) != encoded
    ):
        msg = (
            f"Step infrastructure error for {expected_step_run_id} differs from its "
            "expected owner or canonical encoding"
        )
        raise StoreIntegrityError(msg)
    return record
