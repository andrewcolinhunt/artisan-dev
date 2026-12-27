"""Seal a delivery from a stream of drafts without holding all their content."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast
from uuid import uuid4

from fsspec import AbstractFileSystem

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.stream import StreamedOccurrences
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.execution.assignment import (
    DeliveryIdentity,
    SealedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.curator_result import ArtifactEmission
from artisan.schemas.execution.retained_result import (
    ExternalBinding,
    ExternalCarrier,
    RetainedTableFile,
)
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.io.bounded_io import BATCH_BYTES
from artisan.storage.io.external_carriers import stage_external_carriers
from artisan.storage.io.retained_artifacts import (
    occurrence_artifacts,
    produced_references,
    verified_artifact_content,
)
from artisan.storage.io.retained_seal import (
    seal_delivery,
    stage_artifact_table,
    unsealed_directory,
)
from artisan.storage.io.row_spool import RowSpool
from artisan.utils.hashing import compute_content_digest
from artisan.utils.path import uri_join


def stage_streamed_result(
    staging_root: str,
    delivery: DeliveryIdentity,
    boundary: BoundaryProjection,
    boundary_artifacts: Mapping[OccurrenceAddress, Artifact],
    emissions: Iterable[ArtifactEmission],
    output_specs: dict[str, OutputSpec],
    *,
    invocation_id: str,
    step_number: int,
    complete: Callable[[], SuccessfulDelivery],
    fs: AbstractFileSystem,
    artifact_fs: AbstractFileSystem | None = None,
    max_bytes: int = BATCH_BYTES,
) -> SealedDelivery:
    """Publish each draft's content as it passes and the immutable seal last.

    A draft is validated, finalized and written before the next one is requested,
    so an external file only has to exist until then. Identities, roles and
    parents stay in memory. A failure leaves staging files without a seal.

    Args:
        staging_root: Directory that holds every staged delivery.
        delivery: This entry of the admitted attempt.
        boundary: Projection of the admitted inputs alone.
        boundary_artifacts: Admitted input artifacts by occurrence.
        emissions: Output drafts with their input parents.
        output_specs: Declared outputs by role.
        invocation_id: Producer identity of every streamed occurrence.
        step_number: Origin step given to each finalized artifact.
        complete: Called after the last draft. Closes the commands that produced
            the stream and returns the evidence that they finished.
        fs: Filesystem of the staging root.
        artifact_fs: Filesystem of external artifact files, if different.
        max_bytes: Pending rows to hold before writing them to local scratch.

    Returns:
        The receipt of the sealed delivery.
    """
    directory = unsealed_directory(staging_root, delivery, fs)
    recorded = StreamedOccurrences(
        boundary, output_specs, invocation_id=invocation_id, step_number=step_number
    )
    trusted = {item.artifact_id for item in boundary.occurrences}
    with TemporaryDirectory(prefix="artisan-retained-stage-") as temporary:
        scratch = Path(temporary)
        content = _StreamedContent(directory, scratch, fs, max_bytes)
        for emission in emissions:
            artifact = recorded.record(emission)
            if artifact.artifact_id not in trusted:
                content.add(artifact, artifact_fs)
        completion = SuccessfulDelivery.model_validate(complete())
        if completion.delivery != delivery:
            msg = "Stream completion belongs to another delivery"
            raise StoreIntegrityError(msg)
        projection = recorded.project()
        tables = content.stage()
        references = produced_references(
            projection,
            occurrence_artifacts(projection, content.read_back(), boundary_artifacts),
        )
        return seal_delivery(
            completion,
            BoundaryProjection.model_validate(
                projection.model_copy(
                    update={
                        "references": tuple(
                            sorted(
                                references,
                                key=lambda edge: (edge.source.key, edge.target.key),
                            )
                        )
                    }
                )
            ),
            tables,
            tuple(content.carriers[name] for name in sorted(content.carriers)),
            tuple(content.bindings[key] for key in sorted(content.bindings)),
            directory,
            scratch,
            fs,
        )


class _StreamedContent:
    """Write each content ID once, keeping only a digest to compare repeats."""

    def __init__(
        self, directory: str, scratch: Path, fs: AbstractFileSystem, max_bytes: int
    ) -> None:
        self._directory = directory
        self._scratch = scratch
        self._fs = fs
        self._rows = RowSpool(
            lambda filename: str(scratch / f"{uuid4().hex}-{filename}"),
            max_bytes=max_bytes,
        )
        self._digests: dict[str, str] = {}
        self._kinds: dict[str, type[ArtifactTypeDef]] = {}
        self.carriers: dict[str, ExternalCarrier] = {}
        self.bindings: dict[str, ExternalBinding] = {}

    def add(self, artifact: Artifact, artifact_fs: AbstractFileSystem | None) -> None:
        """Write one finalized artifact and its external file, if its ID is new."""
        artifact_id = cast(str, artifact.artifact_id)
        digest = compute_content_digest(artifact._protected_state_bytes())
        if artifact_id in self._digests:
            if self._digests[artifact_id] != digest:
                msg = "Equal artifact identities have conflicting retained content"
                raise StoreIntegrityError(msg)
            return
        self._digests[artifact_id] = digest
        definition = ArtifactTypeDef.get(artifact.artifact_type)
        self._kinds[definition.key] = definition
        if artifact.EXTERNALLY_BACKED:
            with TemporaryDirectory(dir=self._scratch) as capture:
                carriers, bindings = stage_external_carriers(
                    [(artifact_id, artifact)],
                    self._directory,
                    Path(capture),
                    self._fs,
                    artifact_fs,
                )
            self.carriers.update((item.filename, item) for item in carriers)
            self.bindings.update((item.artifact_id, item) for item in bindings)
        self._rows.add(
            definition.parquet_filename(), artifact.to_row(), definition.polars_schema()
        )

    def stage(self) -> list[RetainedTableFile]:
        """Publish one complete table for each artifact type."""
        return [
            stage_artifact_table(
                kind,
                self._rows.rows(definition.parquet_filename()),
                self._directory,
                self._scratch,
                self._fs,
            )
            for kind, definition in self._kinds.items()
        ]

    def read_back(self) -> Mapping[str, Artifact]:
        """Reread staged content if a type needs it to resolve its references."""
        if all(item.reference_policy() is None for item in self._kinds.values()):
            return {}
        return verified_artifact_content(
            {
                item.table_path: str(self._scratch / item.parquet_filename())
                for item in self._kinds.values()
            },
            {name: uri_join(self._directory, name) for name in self.carriers},
            {key: item.filename for key, item in self.bindings.items()},
            artifact_fs=self._fs,
        )
