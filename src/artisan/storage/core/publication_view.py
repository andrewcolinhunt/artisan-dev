"""Confined, query-owned reads of schema_version=1 and schema_version=2 publications."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from io import BufferedReader, FileIO
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Any, BinaryIO, cast

import polars as pl
from fsspec import AbstractFileSystem

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import ManagedCarrier
from artisan.schemas.execution.retained_result import StagedTableFile
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage._publication_filesystem import _PublicationFileSystem
from artisan.storage._publication_v1 import (
    V1_ARTIFACT_INDEX_SCHEMA,
    V1Carrier,
    V1RetainedInspectionManifest,
    read_v1_parquet,
    read_v1_steps,
    v1_artifact_edges,
    v1_execution_edges,
    v1_role_exports,
    validate_v1_artifact_index,
    validate_v1_run_rows,
)
from artisan.storage._retained_publication import (
    PublicationExport,
    PublicationManifest,
    V2PublicationManifest,
)
from artisan.storage.core.accepted_membership import ACCEPTED_MEMBERSHIP_SCHEMA
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.projected_edges import (
    ARTIFACT_EDGES_SCHEMA,
    EXECUTION_EDGES_SCHEMA,
)
from artisan.storage.core.step_history import select_current_steps
from artisan.storage.core.table_schemas import (
    ARTIFACT_INDEX_SCHEMA,
    ARTIFACT_LOCATIONS_SCHEMA,
    PROVENANCE_CONTEXT_SCHEMA,
    PROVENANCE_EDGES_SCHEMA,
    PROVENANCE_OCCURRENCES_SCHEMA,
    STEPS_SCHEMA,
    UNITS_SCHEMA,
)
from artisan.storage.io.table_payload import capture_table_payload
from artisan.utils.hashing import compute_stream_digest


class PublicationReadScope:
    """Pin a bundle identity while capturing fresh evidence for each query."""

    def __init__(self, publication: PublicationExport) -> None:
        if publication.directory.is_symlink():
            msg = "Inspection root must not be a symbolic link"
            raise StoreIntegrityError(msg)
        self.publication = PublicationExport(publication.directory.resolve())
        self._digest = self.publication.metadata().inspection_digest
        self._current: ContextVar[_PublicationView | None] = ContextVar(
            "artisan_publication_read", default=None
        )
        self.fs = _InspectionFileSystem(self)

    @property
    def files_root(self) -> str:
        """Return the confined root containing the copied carrier inventory."""
        return str(self.publication.directory)

    @property
    def view(self) -> _PublicationView | None:
        """Return only this caller's active captured view."""
        return self._current.get()

    def _manifest(self) -> PublicationManifest:
        if self.view is not None:
            return self.view.manifest
        manifest = self.publication.metadata()
        if manifest.inspection_digest != self._digest:
            msg = "Inspection identity changed since the store was opened"
            raise StoreIntegrityError(msg)
        return manifest

    def validate_binding(
        self, root: str, fs: AbstractFileSystem, storage_options: dict[str, str]
    ) -> None:
        """Reject mixing publication visibility with another filesystem or root."""
        if root != self.files_root or fs is not self.fs or storage_options:
            msg = "Inspection query scope belongs to another store binding"
            raise StoreIntegrityError(msg)
        self._manifest()

    def open_store(self) -> ArtifactStore:
        """Reuse the ordinary read facade without granting live store authority."""
        return ArtifactStore(
            self.files_root,
            fs=self.fs,
            files_root=self.files_root,
            _read_scope=self,
        )

    @contextmanager
    def activate(self) -> Iterator[None]:
        """Share one private capture across nested calls, then discard it."""
        if self.view is not None:
            yield
            return
        manifest = self._manifest()
        with TemporaryDirectory(prefix="artisan-publication-query-") as scratch:
            token = self._current.set(_PublicationView(self, manifest, Path(scratch)))
            try:
                yield
            finally:
                self._current.reset(token)


class _InspectionFileSystem(_PublicationFileSystem):
    """Verify whole selected carriers before exposing their read-only streams."""

    def __init__(self, scope: PublicationReadScope) -> None:
        self.scope = scope
        super().__init__(scope.publication.directory)

    def _mapped(self, path: str) -> str:
        self.scope._manifest()
        candidate = Path(path).absolute()
        if not candidate.is_relative_to(self.directory):
            msg = "Path is outside the publication bundle"
            raise PermissionError(msg)
        for part in (candidate, *candidate.parents):
            if part.is_symlink():
                msg = "Inspection paths must not contain symbolic links"
                raise PermissionError(msg)
            if part == self.directory:
                break
        return super()._mapped(path)

    def _open(self, path: str, mode: str = "rb", **kwargs: Any) -> BinaryIO:
        relative = str(Path(self._mapped(path)).relative_to(self.directory))
        carrier = next(
            (
                item
                for item in self.scope._manifest().carriers
                if item.relative_path == relative
            ),
            None,
        )
        stream = super()._open(path, mode, **kwargs)
        if carrier is None:
            return stream
        return _capture_carrier(stream, carrier, path)


def _capture_carrier(
    stream: BinaryIO, carrier: ManagedCarrier | V1Carrier, path: str
) -> BinaryIO:
    """Copy and verify before returning an independently read-only descriptor."""
    reader: _CapturedCarrier | None = None
    try:
        with stream, NamedTemporaryFile(mode="w+b") as captured:
            identity = compute_stream_digest(
                stream, destination=cast(BinaryIO, captured)
            )
            if identity != (carrier.digest, carrier.size_bytes):
                msg = "Inspection carrier bytes changed"
                raise ArtifactIntegrityError(msg)
            captured.flush()
            raw = FileIO(captured.name, "r")
            try:
                reader = _CapturedCarrier(raw, path)
            except BaseException:
                raw.close()
                raise
        return reader
    except BaseException:
        if reader is not None:
            reader.close()
        raise


class _CapturedCarrier(BufferedReader):
    """Read unlinked, verified bytes through an independently read-only descriptor."""

    def __init__(self, raw: FileIO, path: str) -> None:
        super().__init__(raw)
        self._path = path

    @property
    def name(self) -> str:
        return self._path

    @property
    def mode(self) -> str:
        return "rb"


class _PublicationView:
    """Read metadata and requested typed payloads from one captured manifest (v1 or v2)."""

    def __init__(
        self,
        scope: PublicationReadScope,
        manifest: PublicationManifest,
        scratch: Path,
    ) -> None:
        self.scope = scope
        self.manifest = manifest
        self.scratch = scratch
        self._tables: dict[str, pl.LazyFrame] = {}
        self._index: pl.DataFrame | None = None

    @property
    def files_root(self) -> str:
        return self.scope.files_root

    def validate_binding(
        self, root: str, fs: AbstractFileSystem, storage_options: dict[str, str]
    ) -> None:
        self.scope.validate_binding(root, fs, storage_options)

    def _capture_v2(
        self, item: StagedTableFile, schema: dict[str, Any]
    ) -> pl.LazyFrame:
        if item.table_path not in self._tables:
            captured = capture_table_payload(
                item,
                directory=self.files_root,
                scratch=self.scratch,
                expected_schema=schema,
                fs=self.scope.fs,
            )
            self._tables[item.table_path] = pl.scan_parquet(captured.path)
        return self._tables[item.table_path]

    def _artifact_index(self) -> pl.DataFrame:
        if self._index is None:
            if isinstance(self.manifest, V1RetainedInspectionManifest):
                self._index = read_v1_parquet(
                    self.scope.publication.directory,
                    self.manifest.artifact_index,
                    V1_ARTIFACT_INDEX_SCHEMA,
                )
                validate_v1_artifact_index(self.manifest, self._index)
            else:
                self._index = self._capture_v2(
                    self.manifest.artifact_index, ARTIFACT_INDEX_SCHEMA
                ).collect()
        return self._index

    def scan(self, table: str | TablePath) -> pl.LazyFrame:
        """Scan only the requested metadata or registered artifact table."""
        path = table.value if isinstance(table, TablePath) else table
        if path == TablePath.ARTIFACT_INDEX.value:
            return self._artifact_index().lazy()
        if path == TablePath.ARTIFACT_LOCATIONS.value:
            return self._locations().lazy()
        if path == TablePath.STEPS.value:
            return self._lifecycle()
        if isinstance(self.manifest, V2PublicationManifest):
            if path == TablePath.UNITS.value:
                return self._capture_v2(self.manifest.units, UNITS_SCHEMA)
            if path == TablePath.PROVENANCE_EDGES.value:
                return self._capture_v2(
                    self.manifest.provenance_edges, PROVENANCE_EDGES_SCHEMA
                )
            if path == TablePath.PROVENANCE_OCCURRENCES.value:
                return self._capture_v2(
                    self.manifest.provenance_occurrences, PROVENANCE_OCCURRENCES_SCHEMA
                )
            if path == TablePath.PROVENANCE_CONTEXT.value:
                return self._capture_v2(
                    self.manifest.provenance_context, PROVENANCE_CONTEXT_SCHEMA
                )
        return self._content(path)

    def artifact_edges(self, *, direct: bool) -> pl.LazyFrame:
        if isinstance(self.manifest, V1RetainedInspectionManifest):
            return v1_artifact_edges(
                self.manifest,
                direct=direct,
                directory=self.scope.publication.directory,
            ).lazy()
        relation = "association" if direct else "parent"
        units = (
            self.scan(TablePath.UNITS)
            .filter(
                pl.col("status").is_in(["completed", "reused"])
                & pl.col("replay_of_unit_id").is_null()
            )
            .select("unit_id")
        )
        boundary_occ = (
            self.scan(TablePath.PROVENANCE_OCCURRENCES)
            .filter(pl.col("kind").is_in(["input", "context"]))
            .select(
                "unit_id",
                pl.col("occurrence_key").alias("source_key"),
                pl.lit(True).alias("_is_boundary"),
            )
            .unique()
        )
        return (
            self.scan(TablePath.PROVENANCE_EDGES)
            .filter(
                (pl.col("relation") == relation)
                & (pl.col("source_artifact_id") != pl.col("target_artifact_id"))
            )
            .join(units, on="unit_id", how="semi")
            .join(boundary_occ, on=["unit_id", "source_key"], how="left")
            .select(
                pl.col("unit_id").alias("execution_run_id"),
                "source_artifact_id",
                "target_artifact_id",
                "source_artifact_type",
                "target_artifact_type",
                "source_role",
                "target_role",
                pl.col("_is_boundary").fill_null(False).alias("step_boundary"),
            )
            .unique()
            .cast(cast(Any, ARTIFACT_EDGES_SCHEMA))
        )

    def execution_edges(self) -> pl.LazyFrame:
        if isinstance(self.manifest, V1RetainedInspectionManifest):
            return v1_execution_edges(self.manifest).lazy()
        units = (
            self.scan(TablePath.UNITS)
            .filter(
                pl.col("status").is_in(["completed", "reused"])
                & pl.col("replay_of_unit_id").is_null()
            )
            .select("unit_id")
        )
        return (
            self.scan(TablePath.PROVENANCE_OCCURRENCES)
            .filter(pl.col("kind").is_in(["input", "output"]))
            .join(units, on="unit_id", how="semi")
            .select(
                pl.col("unit_id").alias("execution_run_id"),
                pl.col("kind").alias("direction"),
                "role",
                "artifact_id",
            )
            .unique()
            .cast(cast(Any, EXECUTION_EDGES_SCHEMA))
        )

    def _locations(self) -> pl.DataFrame:
        carriers = {item.digest: item for item in self.manifest.carriers}
        return pl.DataFrame(
            [
                {
                    "artifact_id": binding.artifact_id,
                    "uri": str(
                        self.scope.publication.directory
                        / carriers[binding.carrier_digest].relative_path
                    ),
                }
                for binding in self.manifest.external_bindings
            ],
            schema=ARTIFACT_LOCATIONS_SCHEMA,
        )

    def _content(self, path: str) -> pl.LazyFrame:
        definition = next(
            (
                item
                for item in ArtifactTypeDef.get_all().values()
                if item.table_path == path
            ),
            None,
        )
        if definition is None:
            msg = "Inspection content type must be registered by the caller"
            raise ValueError(msg)
        if isinstance(self.manifest, V1RetainedInspectionManifest):
            v1_item = next(
                (entry for entry in self.manifest.tables if entry.table_path == path),
                None,
            )
            if v1_item is None:
                if (
                    self._artifact_index()
                    .filter(pl.col("artifact_type") == definition.key)
                    .height
                ):
                    msg = "Inspection index has no corresponding content payload"
                    raise StoreIntegrityError(msg)
                return pl.DataFrame(schema=definition.polars_schema()).lazy()
            frame = read_v1_parquet(
                self.scope.publication.directory, v1_item, definition.polars_schema()
            ).lazy()
        else:
            v2_item = next(
                (entry for entry in self.manifest.tables if entry.table_path == path),
                None,
            )
            if v2_item is None:
                if (
                    self._artifact_index()
                    .filter(pl.col("artifact_type") == definition.key)
                    .height
                ):
                    msg = "Inspection index has no corresponding content payload"
                    raise StoreIntegrityError(msg)
                return pl.DataFrame(schema=definition.polars_schema()).lazy()
            frame = self._capture_v2(v2_item, definition.polars_schema())
        index = (
            frame.select("artifact_id", "origin_step_number", "metadata")
            .with_columns(pl.lit(definition.key).alias("artifact_type"))
            .select(list(ARTIFACT_INDEX_SCHEMA))
            .collect()
        )
        expected = self._artifact_index().filter(
            pl.col("artifact_type") == definition.key
        )
        if not index.sort("artifact_id").equals(expected.sort("artifact_id")):
            msg = "Inspection content changed protected index metadata"
            raise StoreIntegrityError(msg)
        return frame

    def _lifecycle(self) -> pl.LazyFrame:
        if isinstance(self.manifest, V1RetainedInspectionManifest):
            runs = self.manifest.runs
            if runs is None:
                msg = "Inspection bundle has no run inventory"
                raise ValueError(msg)
            return read_v1_steps(
                self.scope.publication.directory, runs.lifecycle
            ).lazy()
        return self._capture_v2(self.manifest.steps, STEPS_SCHEMA)

    def step_names(self, pipeline_run_id: str | None) -> dict[int, str]:
        from artisan.orchestration.engine.publication_runs import _validate_run_rows

        attempts = _validate_run_rows(self.manifest, self._lifecycle().collect())
        return {
            state.step_number: state.step_name
            for state in select_current_steps(attempts, pipeline_run_id)
        }

    def accepted_artifact_ids_by_step(
        self, artifact_type: str, *, pipeline_run_id: str | None = None
    ) -> dict[int, set[str]]:
        """Read current accepted exports from the captured publication inventory."""
        if isinstance(self.manifest, V1RetainedInspectionManifest):
            attempts = validate_v1_run_rows(self.manifest, self._lifecycle().collect())
            selected: dict[int, set[str]] = {}
            for state in select_current_steps(attempts, pipeline_run_id):
                for item in (occ for _, occ in v1_role_exports(self.manifest, state)):
                    if item.artifact_type == artifact_type:
                        selected.setdefault(state.step_number, set()).add(
                            item.artifact_id
                        )
            return selected

        membership = self.accepted_membership_df(pipeline_run_id=pipeline_run_id)
        rows = (
            membership.filter(pl.col("artifact_type") == artifact_type)
            .select("step_number", "artifact_id")
            .iter_rows()
        )
        selected_v2: dict[int, set[str]] = {}
        for number, artifact_id in rows:
            selected_v2.setdefault(int(number), set()).add(artifact_id)
        return selected_v2

    def accepted_membership_df(
        self, *, pipeline_run_id: str | None = None
    ) -> pl.DataFrame:
        """Read run-scoped accepted membership with roles and origin steps."""
        from artisan.orchestration.engine.publication_runs import _validate_run_rows

        attempts = _validate_run_rows(self.manifest, self._lifecycle().collect())
        states = select_current_steps(attempts, pipeline_run_id)
        if isinstance(self.manifest, V1RetainedInspectionManifest):
            rows = [
                (
                    state.pipeline_run_id,
                    state.step_number,
                    state.step_name,
                    state.step_run_id,
                    role,
                    item.artifact_type,
                    item.artifact_id,
                )
                for state in states
                for role, item in v1_role_exports(self.manifest, state)
            ]
            if not rows:
                return pl.DataFrame(schema=ACCEPTED_MEMBERSHIP_SCHEMA)
            base_schema = {
                k: v
                for k, v in ACCEPTED_MEMBERSHIP_SCHEMA.items()
                if k != "origin_step_number"
            }
            base = pl.DataFrame(rows, schema=base_schema, orient="row").unique()
            index = self._artifact_index().select("artifact_id", "origin_step_number")
            return (
                base.join(index, on="artifact_id", how="left")
                .select(list(ACCEPTED_MEMBERSHIP_SCHEMA))
                .sort("step_number", "role", "artifact_id")
            )

        usable = [
            state
            for state in states
            if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
        ]
        if not usable:
            return pl.DataFrame(schema=ACCEPTED_MEMBERSHIP_SCHEMA)
        step_meta = pl.DataFrame(
            [
                {
                    "pipeline_run_id": state.pipeline_run_id,
                    "step_number": state.step_number,
                    "step_name": state.step_name,
                    "step_run_id": state.step_run_id,
                }
                for state in usable
            ],
            schema={
                "pipeline_run_id": pl.String,
                "step_number": pl.Int32,
                "step_name": pl.String,
                "step_run_id": pl.String,
            },
        )
        settled_units = (
            self.scan(TablePath.UNITS)
            .filter(
                pl.col("step_run_id").is_in([s.step_run_id for s in usable])
                & pl.col("status").is_in(["completed", "reused"])
            )
            .select("unit_id", "step_run_id")
        )
        outputs = (
            self.scan(TablePath.PROVENANCE_OCCURRENCES)
            .filter(pl.col("kind") == "output")
            .join(settled_units, on="unit_id", how="inner")
            .select("step_run_id", "role", "artifact_type", "artifact_id")
            .unique()
            .collect()
        )
        if outputs.is_empty():
            return pl.DataFrame(schema=ACCEPTED_MEMBERSHIP_SCHEMA)
        index = self._artifact_index().select("artifact_id", "origin_step_number")
        return (
            outputs.join(step_meta, on="step_run_id", how="inner")
            .join(index, on="artifact_id", how="left")
            .select(list(ACCEPTED_MEMBERSHIP_SCHEMA))
            .sort("step_number", "role", "artifact_id")
        )
