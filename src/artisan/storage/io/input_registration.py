"""Persist raw file inputs through Phases 1-2 before curator execution.

Persisted FileRefArtifact rows and managed carriers remain invisible to external
readers (via FixedStoreView.committed_index) until the consuming curator unit
settles in orchestration/units; the executing curator sees them via
view.unit_inputs.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import polars as pl
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import ArtifactIntegrityError
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.core.table_schemas import (
    ARTIFACT_INDEX_SCHEMA,
    ARTIFACT_LOCATIONS_SCHEMA,
)
from artisan.storage.io.input_registration_sources import (
    RegisteredInput,
    capture_raw_inputs,
    normalize_raw_uri,
    resolve_raw_inputs,
)
from artisan.storage.io.publication import publish_immutable_file
from artisan.utils.hashing import compute_stream_digest
from artisan.utils.path import uri_join

if TYPE_CHECKING:
    from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class RegisteredRawInputs:
    """Ordered raw inputs persisted into files_root and artifacts/* (Phases 1-2)."""

    inputs: tuple[RegisteredInput, ...]
    artifacts: dict[str, FileRefArtifact]


def register_raw_inputs(
    committer: RetainedCommitter,
    uris: Sequence[str],
    *,
    step_run_id: str,
    step_number: int,
    operation_name: str,
    storage: StorageConfig,
    check_cancelled: Callable[[], None] | None = None,
    checkpoint: Callable[[str], None] | None = None,
) -> RegisteredRawInputs:
    """Copy raw files to files_root (Phase 1) and persist FileRef rows (Phase 2)."""
    del step_run_id
    if type(step_number) is not int or step_number < 0 or not operation_name:
        msg = "Registration requires a nonnegative step and operation name"
        raise ValueError(msg)
    requested = tuple(normalize_raw_uri(uri) for uri in uris)
    if not requested:
        msg = "Raw registration requires at least one input"
        raise ValueError(msg)
    check = check_cancelled or _continue
    notify = checkpoint or _ignore_checkpoint

    check()
    sources = resolve_raw_inputs(requested, storage)
    with TemporaryDirectory(prefix="artisan-raw-inputs-") as scratch:
        captured = capture_raw_inputs(
            sources, Path(scratch), step_number=step_number, check_cancelled=check
        )
        notify("captured")
        check()
        with committer._lock:
            # Phase 1: publish managed carriers into files_root, verifying any existing copy.
            for carrier in captured.carriers.values():
                dest = uri_join(committer.files_root, carrier.relative_path)
                if committer.fs.exists(dest):
                    with committer.fs.open(dest, "rb", cache_type="none") as stream:
                        existing_digest, existing_size = compute_stream_digest(stream)
                    if (
                        existing_digest != carrier.digest
                        or existing_size != carrier.size_bytes
                    ):
                        msg = (
                            f"Existing managed carrier {dest!r} failed integrity check: "
                            f"expected {carrier.digest}, got {existing_digest}"
                        )
                        raise ArtifactIntegrityError(msg)
                publish_immutable_file(
                    committer.fs,
                    dest,
                    str(captured.paths[carrier.digest]),
                    source_fs=LocalFileSystem(),
                )
            notify("phase1_files")

            # Phase 2: persist FileRef content, locations, and index rows.
            bound_artifacts: dict[str, FileRefArtifact] = {}
            content_rows = []
            location_rows = []
            index_rows = []
            for artifact_id, artifact in sorted(captured.artifacts.items()):
                assert artifact.content_hash is not None
                carrier = captured.carriers[artifact.content_hash]
                uri = uri_join(committer.files_root, carrier.relative_path)
                bound = artifact._with_managed_location(uri)
                assert isinstance(bound, FileRefArtifact)
                bound_artifacts[artifact_id] = bound
                row = bound.to_row()
                content_rows.append(row)
                location_rows.append({"artifact_id": artifact_id, "uri": uri})
                index_rows.append(
                    {
                        "artifact_id": artifact_id,
                        "artifact_type": bound.artifact_type,
                        "origin_step_number": bound.origin_step_number,
                        "metadata": row["metadata"],
                    }
                )

            committer.append_content_dataframe(
                "artifacts/file_refs",
                pl.DataFrame(content_rows, schema=FileRefArtifact.POLARS_SCHEMA),
                FileRefArtifact.POLARS_SCHEMA,
            )
            notify("table:artifacts/file_refs")
            committer.append_dataframe(
                TablePath.ARTIFACT_LOCATIONS.value,
                pl.DataFrame(location_rows, schema=ARTIFACT_LOCATIONS_SCHEMA),
                ARTIFACT_LOCATIONS_SCHEMA,
                deduplicate_on=("artifact_id", "uri"),
            )
            notify("table:artifacts/locations")
            committer.append_dataframe(
                TablePath.ARTIFACT_INDEX.value,
                pl.DataFrame(index_rows, schema=ARTIFACT_INDEX_SCHEMA),
                ARTIFACT_INDEX_SCHEMA,
                deduplicate_on=("artifact_id",),
            )
            notify("complete")
            return RegisteredRawInputs(
                inputs=captured.inputs,
                artifacts=bound_artifacts,
            )


def _continue() -> None:
    return None


def _ignore_checkpoint(_stage: str) -> None:
    return None
