"""Seal a delivery from a stream of drafts without holding all their content."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast
from uuid import uuid4

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from pydantic import JsonValue

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.stream import StreamedOccurrences
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.execution.assignment import SealedDelivery, SuccessfulDelivery
from artisan.schemas.execution.retained_result import (
    ExternalBinding,
    ExternalCarrier,
    RetainedTableFile,
)
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.io.bounded_io import BATCH_BYTES
from artisan.storage.io.external_carriers import stage_external_carriers
from artisan.storage.io.publication import publish_immutable_file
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


@dataclass(frozen=True)
class StreamedResult:
    """A finished stream whose files are complete in local scratch, but not sealed."""

    projection: BoundaryProjection
    tables: tuple[RetainedTableFile, ...]
    carriers: tuple[ExternalCarrier, ...]
    bindings: tuple[ExternalBinding, ...]
    scratch: Path
    metadata: Mapping[str, JsonValue]


class StreamedResultWriter:
    """Write each draft of a stream to local scratch as it passes.

    A draft is validated, finalized and written before the next one is requested,
    so an external file only has to exist until then. Identities, roles, parents
    and one digest for each content ID stay in memory.
    """

    def __init__(
        self,
        occurrences: StreamedOccurrences,
        scratch: Path,
        *,
        max_bytes: int = BATCH_BYTES,
    ) -> None:
        """Bind the record of the stream and the directory for its content.

        Args:
            occurrences: Checks each draft and keeps its identity.
            scratch: Empty local directory that outlives the seal.
            max_bytes: Pending rows to hold before writing them.
        """
        self._occurrences = occurrences
        self._scratch = scratch
        self._rows = RowSpool(
            lambda filename: str(scratch / f"{uuid4().hex}-{filename}"),
            max_bytes=max_bytes,
        )
        self._digests: dict[str, str] = {}
        self._kinds: dict[str, type[ArtifactTypeDef]] = {}
        self._carriers: dict[str, ExternalCarrier] = {}
        self._bindings: dict[str, ExternalBinding] = {}

    def add(self, emission: object) -> None:
        """Check one draft, then write its content if its ID is new."""
        self._write([self._occurrences.record(emission)])

    def add_result(self, result: ArtifactResult) -> None:
        """Check a complete result, then write its content.

        Each external file is copied once, however many artifacts it holds.
        """
        self._write(self._occurrences.record_result(result))

    def _write(self, artifacts: Iterable[Artifact]) -> None:
        external = []
        for artifact in artifacts:
            artifact_id = cast(str, artifact.artifact_id)
            digest = compute_content_digest(artifact._protected_state_bytes())
            if artifact_id in self._digests:
                if self._digests[artifact_id] != digest:
                    msg = "Equal artifact identities have conflicting retained content"
                    raise StoreIntegrityError(msg)
                continue
            self._digests[artifact_id] = digest
            definition = ArtifactTypeDef.get(artifact.artifact_type)
            self._kinds[definition.key] = definition
            if artifact.EXTERNALLY_BACKED:
                external.append((artifact_id, artifact))
            self._rows.add(
                definition.parquet_filename(),
                artifact.to_row(),
                definition.polars_schema(),
            )
        if external:
            self._copy_files(external)

    def _copy_files(self, content: Sequence[tuple[str, Artifact]]) -> None:
        with TemporaryDirectory(dir=self._scratch) as capture:
            carriers, bindings = stage_external_carriers(
                content, _files(self._scratch), Path(capture), LocalFileSystem(), None
            )
        self._carriers.update((item.filename, item) for item in carriers)
        self._bindings.update((item.artifact_id, item) for item in bindings)

    def finish(self, metadata: Mapping[str, JsonValue] | None = None) -> StreamedResult:
        """Complete the files and resolve what each produced artifact requires."""
        projection = self._occurrences.project()
        tables = tuple(
            stage_artifact_table(
                kind,
                self._rows.rows(definition.parquet_filename()),
                _files(self._scratch),
                self._scratch,
                LocalFileSystem(),
            )
            for kind, definition in self._kinds.items()
        )
        references = produced_references(
            projection, occurrence_artifacts(projection, self._read_back(tables), None)
        )
        ordered = sorted(
            references, key=lambda edge: (edge.source.key, edge.target.key)
        )
        return StreamedResult(
            BoundaryProjection.model_validate(
                projection.model_copy(update={"references": tuple(ordered)})
            ),
            tables,
            tuple(self._carriers[name] for name in sorted(self._carriers)),
            tuple(self._bindings[key] for key in sorted(self._bindings)),
            self._scratch,
            metadata or {},
        )

    def _read_back(
        self, tables: tuple[RetainedTableFile, ...]
    ) -> Mapping[str, Artifact]:
        """Reread the content if a type needs it to resolve its references."""
        if all(item.reference_policy() is None for item in self._kinds.values()):
            return {}
        directory = _files(self._scratch)
        return verified_artifact_content(
            {item.table_path: uri_join(directory, item.filename) for item in tables},
            {name: uri_join(directory, name) for name in self._carriers},
            {key: item.filename for key, item in self._bindings.items()},
        )


def stage_streamed_result(
    staging_root: str,
    completion: SuccessfulDelivery,
    streamed: StreamedResult,
    *,
    fs: AbstractFileSystem,
) -> SealedDelivery:
    """Publish the files of a finished stream and the immutable seal last.

    Commands must already be closed. A failure leaves staging files without a seal.
    """
    completion = SuccessfulDelivery.model_validate(completion)
    directory = unsealed_directory(staging_root, completion.delivery, fs)
    filenames = [item.filename for item in streamed.carriers]
    filenames += [item.filename for item in streamed.tables]
    for filename in filenames:
        publish_immutable_file(
            fs,
            uri_join(directory, filename),
            uri_join(_files(streamed.scratch), filename),
            source_fs=LocalFileSystem(),
        )
    return seal_delivery(
        completion,
        streamed.projection,
        streamed.tables,
        streamed.carriers,
        streamed.bindings,
        directory,
        streamed.scratch,
        fs,
        metadata=streamed.metadata,
    )


def _files(scratch: Path) -> str:
    """Locate the complete files, apart from the parts that they are made of."""
    return str(scratch / "files")
