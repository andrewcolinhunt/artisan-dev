"""Bottom-up Delta Lake store committer, snapshot pinner, and garbage collector."""

from __future__ import annotations

import json
import logging
import os
import shutil
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
from deltalake import DeltaTable, write_deltalake
from deltalake.transaction import CommitProperties
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.external import open_external
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import AdmissionRecord, ManagedCarrier
from artisan.schemas.execution.retained_result import UnitDoneMarker
from artisan.schemas.execution.store_snapshot import StoreSnapshot, TableVersion
from artisan.schemas.orchestration.output_reference import StoreIdentity
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    StepStatus,
)
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.core.provenance_rows import (
    projection_to_frames,
    remap_reused_provenance,
)
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.core.table_schemas import (
    ARTIFACT_INDEX_SCHEMA,
    ARTIFACT_LOCATIONS_SCHEMA,
    COMPACTABLE_FRAMEWORK_TABLES,
    FRAMEWORK_SCHEMAS,
    PROVENANCE_CONTEXT_SCHEMA,
    PROVENANCE_EDGES_SCHEMA,
    PROVENANCE_OCCURRENCES_SCHEMA,
    STEPS_SCHEMA,
    TOP_DOWN_FRAMEWORK_TABLES,
    UNITS_SCHEMA,
    get_physical_schema_for_path,
    is_content_table_path,
)
from artisan.storage.io.bounded_io import iter_parquet_frames
from artisan.storage.io.delta_files import (
    DeltaTablePool,
    frame_to_delta_arrow,
    polars_to_delta_arrow_schema,
    table_exists,
)
from artisan.storage.io.publication import (
    is_publication_temporary,
    publish_immutable_file,
)
from artisan.storage.io.table_payload import verify_staged_parquet
from artisan.storage.io.writer_lock import StoreWriter
from artisan.utils.hashing import compute_stream_digest
from artisan.utils.path import uri_join

logger = logging.getLogger(__name__)

ADAPTIVE_BATCH_UNITS = 64
ADAPTIVE_BATCH_BYTES = 64 * 1024 * 1024
ADAPTIVE_BATCH_MAX_AGE_SECONDS = 2.0


@dataclass(frozen=True)
class StagedUnitCommit:
    """One completed worker unit staged under staging_root/<run>/<step>/unit_<i>/."""

    done_uri: str
    marker: UnitDoneMarker
    input_dir: Path | None = None
    boundary_artifacts: Mapping[OccurrenceAddress, Artifact] | None = None


@dataclass(frozen=True)
class ReusedUnitCommit:
    """One cache-hit unit whose provenance is copied under its own unit_id."""

    unit_id: str
    pipeline_run_id: str
    step_run_id: str
    step_number: int
    unit_index: int
    match_key: str | None
    recipe_digest: str
    software_digest: str
    software_cacheable: bool
    source_unit_id: str
    target_boundary: BoundaryProjection
    assignment_id: str
    input_roles: tuple[str, ...]
    output_roles: tuple[str, ...]
    key_remap: Mapping[str, str] | None = None
    replay_of_unit_id: str | None = None
    duration_seconds: float | None = 0.0


@dataclass(frozen=True)
class FailedUnitCommit:
    """One failed or cancelled unit to settle in orchestration/units."""

    unit_id: str
    pipeline_run_id: str
    step_run_id: str
    step_number: int
    unit_index: int
    status: str  # "failed" | "cancelled"
    match_key: str | None
    recipe_digest: str
    software_digest: str
    software_cacheable: bool
    read_beyond_inputs: bool
    input_roles: tuple[str, ...]
    output_roles: tuple[str, ...]
    error: str | None
    boundary: BoundaryProjection | None = None
    assignment_id: str | None = None
    artifacts: Mapping[OccurrenceAddress, Artifact] | None = None
    reused_from_unit_id: str | None = None
    replay_of_unit_id: str | None = None
    duration_seconds: float | None = None
    input_dir: Path | None = None


@dataclass(frozen=True)
class GCReport:
    """Summary of orphaned rows and files swept by garbage collection."""

    removed_provenance_rows: int = 0
    removed_artifact_rows: int = 0
    removed_carrier_files: int = 0
    removed_temp_files: int = 0
    vacuumed_tables: tuple[str, ...] = ()


class RetainedCommitter:
    """Single-writer controller store owning bottom-up Delta commits and snapshots."""

    # Optional test hook invoked as _checkpoint(stage: str, table_path: str | None)
    _checkpoint: Callable[[str, str | None], None] | None = None

    def __init__(
        self,
        delta_root: str,
        files_root: str,
        *,
        fs: AbstractFileSystem,
        storage_options: dict[str, str] | None = None,
        writer: StoreWriter | None = None,
    ) -> None:
        self.delta_root = delta_root
        self.files_root = files_root
        self.fs = fs
        self.storage_options = dict(storage_options or {})
        self._writer = writer
        self._lock = writer.commit_lock if writer is not None else threading.RLock()
        self._steps_lock = (
            writer.journal_lock if writer is not None else threading.RLock()
        )
        self._tables = DeltaTablePool(delta_root, storage_options=self.storage_options)
        self._steps_tables = DeltaTablePool(
            delta_root, storage_options=self.storage_options
        )
        self._closed = False

    @property
    def closed(self) -> bool:
        """Return whether this committer has been closed."""
        return self._closed

    @property
    def writer(self) -> StoreWriter | None:
        """Return the underlying writer lock handle, if any."""
        return self._writer

    @property
    def holds_writer_lock(self) -> bool:
        """Return whether this committer owns an active OS writer lock."""
        return self._writer is not None and self._writer.lock_held

    @property
    def store_identity(self) -> StoreIdentity:
        """Return the normalized identity of this store root."""
        dt = self.open_table(TablePath.STEPS.value)
        if dt is None:
            msg = "Store steps table is missing"
            raise StoreIntegrityError(msg)
        return StoreIdentity(
            delta_root=os.path.realpath(str(self.fs._strip_protocol(self.delta_root))),
            files_root=os.path.realpath(str(self.fs._strip_protocol(self.files_root))),
            steps_table_id=str(dt.metadata().id),
        )

    def rename_writer(self, name: str) -> None:
        """Update the diagnostic writer name in writer.lock."""
        if self._writer is not None:
            self._writer.rename(name)

    def close(self) -> None:
        """Release the writer lock and drop persistent DeltaTable handles."""
        if self._closed:
            return
        self._closed = True
        with self._lock, self._steps_lock:
            self._tables.invalidate()
            self._steps_tables.invalidate()
        if self._writer is not None:
            self._writer.release()

    @contextmanager
    def close_on_failure(self) -> Iterator[None]:
        """Release the writer lock if initialization raises."""
        try:
            yield
        except BaseException:
            self.close()
            raise

    def invalidate_handles(self) -> None:
        """Drop cached DeltaTable handles so subsequent operations reopen fresh state."""
        with self._lock, self._steps_lock:
            self._tables.invalidate()
            self._steps_tables.invalidate()

    def _notify(self, stage: str, table_path: str | None = None) -> None:
        hook = self._checkpoint
        if hook is not None:
            hook(stage, table_path)

    def initialize(self) -> None:
        """Create all 7 framework tables and currently registered artifact tables."""
        with self._lock, self._steps_lock:
            for table, schema in FRAMEWORK_SCHEMAS.items():
                pool = self._steps_tables if table == TablePath.STEPS else self._tables
                pool.ensure_table(table.value, schema)
            self.create_type_tables()

    def create_type_tables(self) -> None:
        """Ensure a Delta table exists for every registered ArtifactTypeDef."""
        with self._lock:
            for definition in ArtifactTypeDef.get_all().values():
                self._tables.ensure_table(
                    definition.table_path, definition.polars_schema()
                )

    def append_dataframe(
        self,
        table_path: str,
        frame: pl.DataFrame,
        schema: Mapping[str, Any],
        *,
        deduplicate_on: Sequence[str] | None = None,
    ) -> int:
        """Append a small DataFrame to ``table_path`` under the controller lock."""
        with self._lock:
            return self._tables.append_dataframe(
                table_path, frame, schema, deduplicate_on=deduplicate_on
            )

    def append_content_dataframe(
        self,
        table_path: str,
        frame: pl.DataFrame,
        schema: Mapping[str, Any],
    ) -> int:
        """Append a content DataFrame deduplicated on ``artifact_id``."""
        return self.append_dataframe(
            table_path, frame, schema, deduplicate_on=("artifact_id",)
        )

    def append_step_row(
        self, row: dict[str, Any], *, compact_if_needed: bool = False
    ) -> None:
        """Append one step lifecycle row to orchestration/steps."""
        with self._steps_lock:
            frame = pl.DataFrame([row], schema=STEPS_SCHEMA)
            self._steps_tables.append_dataframe(
                TablePath.STEPS.value,
                frame,
                STEPS_SCHEMA,
                deduplicate_on=("step_run_id", "state_sequence"),
            )
        if compact_if_needed:
            self.maybe_compact_framework_tables()

    def maybe_compact_framework_tables(self) -> list[str]:
        """Run non-VACUUM compaction + checkpoint on narrow tables >= 100 files."""
        compacted: list[str] = []
        data_tables = [
            table.value
            for table in COMPACTABLE_FRAMEWORK_TABLES
            if table != TablePath.STEPS
        ]
        with self._lock:
            compacted.extend(self._tables.maybe_compact(data_tables))
        if TablePath.STEPS in COMPACTABLE_FRAMEWORK_TABLES:
            with self._steps_lock:
                compacted.extend(
                    self._steps_tables.maybe_compact([TablePath.STEPS.value])
                )
        return compacted

    def open_table(
        self, table_path: str, *, version: int | None = None
    ) -> DeltaTable | None:
        """Open a Delta table at the latest or a pinned historical version."""
        uri = uri_join(self.delta_root, table_path)
        if version is None:
            if table_path == TablePath.STEPS.value:
                with self._steps_lock:
                    return self._steps_tables.open_if_exists(table_path)
            return self._tables.open_if_exists(table_path)
        if not table_exists(uri, fs=self.fs):
            return None
        return DeltaTable(
            uri, version=version, storage_options=self.storage_options or None
        )

    def scan_table(
        self, table_path: str | TablePath, *, version: int | None = None
    ) -> pl.LazyFrame:
        """Scan a framework or content table at the latest or pinned version."""
        path = table_path.value if isinstance(table_path, TablePath) else table_path
        schema = get_physical_schema_for_path(path)
        dt = self.open_table(path, version=version)
        if dt is None:
            return pl.DataFrame(schema=schema).lazy()
        scan = pl.scan_delta(dt)
        if dict(scan.collect_schema()) != schema:
            msg = f"Table {path!r} has an unexpected schema"
            raise StoreIntegrityError(msg)
        return scan

    def capture_snapshot(self) -> StoreSnapshot:
        """Pin Delta table versions strictly top-down (reverse of write order)."""
        assert_retained_store(self.delta_root, self.fs)
        versions: dict[str, int] = {}
        # 1. Pin framework tables strictly top-down: steps -> units -> provenance -> index/locations.
        for table in TOP_DOWN_FRAMEWORK_TABLES:
            dt = self.open_table(table.value)
            if dt is not None:
                versions[table.value] = dt.version()
        # 2. Pin all existing content tables under artifacts/.
        content_paths = self._discover_content_tables()
        for path in content_paths:
            dt = self.open_table(path)
            if dt is not None:
                versions[path] = dt.version()
        return StoreSnapshot(
            tables=tuple(
                TableVersion(table_path=path, version=versions[path])
                for path in sorted(versions)
            )
        )

    def _discover_content_tables(self) -> list[str]:
        found: set[str] = {
            defn.table_path for defn in ArtifactTypeDef.get_all().values()
        }
        artifacts_dir = Path(
            str(self.fs._strip_protocol(uri_join(self.delta_root, "artifacts")))
        )
        if artifacts_dir.is_dir():
            for entry in artifacts_dir.iterdir():
                rel = f"artifacts/{entry.name}"
                if is_content_table_path(rel) and (entry / "_delta_log").is_dir():
                    found.add(rel)
        return sorted(found)

    def commit_completed_batch(
        self,
        batch: Sequence[StagedUnitCommit],
        *,
        preserve_staging: bool = False,
    ) -> int:
        """Execute bottom-up Phases 1-5 for a batch of completed staged units.

        Returns the number of newly settled unit rows written to orchestration/units.
        """
        if not batch:
            return 0
        with self._lock:
            self.create_type_tables()
            # Pre-validate staged file inventories before mutating store tables.
            staged_entries: list[tuple[StagedUnitCommit, Path]] = []
            seen_batch_uids: set[str] = set()
            for item in batch:
                if item.marker.unit_id in seen_batch_uids:
                    continue
                seen_batch_uids.add(item.marker.unit_id)
                unit_dir = Path(item.done_uri).parent
                for table in item.marker.tables:
                    expected_schema = get_physical_schema_for_path(table.table_path)
                    verify_staged_parquet(
                        table, directory=unit_dir, expected_schema=expected_schema
                    )
                for carrier in item.marker.carriers:
                    cpath = unit_dir / carrier.filename
                    if not cpath.is_file() or cpath.is_symlink():
                        msg = f"Staged carrier missing: {carrier.filename}"
                        raise StoreIntegrityError(msg)
                    if cpath.stat().st_size != carrier.size_bytes:
                        msg = (
                            f"Staged carrier {carrier.filename!r} size mismatch: "
                            f"{cpath.stat().st_size} != {carrier.size_bytes}"
                        )
                        raise StoreIntegrityError(msg)
                staged_entries.append((item, unit_dir))

            # Phase 1: Managed carrier files into files_root (atomic os.link).
            for item, unit_dir in staged_entries:
                for carrier in item.marker.carriers:
                    dest = uri_join(self.files_root, carrier.relative_path)
                    publish_immutable_file(
                        self.fs,
                        dest,
                        str(unit_dir / carrier.filename),
                        source_fs=LocalFileSystem(),
                    )
            self._notify("phase1_files", None)

            # Phase 2: Content tables (two-pass key-only streaming dedup), locations, index.
            # Include boundary input tables/carriers from input_dir first so literal
            # in-memory inputs (and passthrough aliases) keep their original content and
            # remain replayable after transient input_dir cleanup.
            content_files_by_table: dict[str, list[Path]] = {}
            location_rows: list[dict[str, str]] = []
            direct_boundary_artifacts: dict[str, Artifact] = {}
            for item, _unit_dir in staged_entries:
                if item.input_dir is not None:
                    admission_file = item.input_dir / "admission.json"
                    if admission_file.is_file():
                        admission = AdmissionRecord.model_validate_json(
                            admission_file.read_bytes()
                        )
                        carriers_by_digest = {c.digest: c for c in admission.carriers}
                        for input_binding in admission.external_bindings:
                            input_carrier = carriers_by_digest[
                                input_binding.carrier_digest
                            ]
                            location_rows.append(
                                {
                                    "artifact_id": input_binding.artifact_id,
                                    "uri": uri_join(
                                        self.files_root, input_carrier.relative_path
                                    ),
                                }
                            )
                        for table in admission.tables:
                            if is_content_table_path(table.table_path):
                                tpath = item.input_dir / table.filename
                                if tpath.is_file():
                                    content_files_by_table.setdefault(
                                        table.table_path, []
                                    ).append(tpath)
                if item.boundary_artifacts:
                    for art in item.boundary_artifacts.values():
                        if art.artifact_id is not None:
                            direct_boundary_artifacts.setdefault(art.artifact_id, art)

            if direct_boundary_artifacts:
                self._persist_artifact_mapping(direct_boundary_artifacts)

            for item, unit_dir in staged_entries:
                carrier_by_name = {c.filename: c for c in item.marker.carriers}
                for binding in item.marker.external_bindings:
                    carrier = carrier_by_name[binding.filename]
                    location_rows.append(
                        {
                            "artifact_id": binding.artifact_id,
                            "uri": uri_join(self.files_root, carrier.relative_path),
                        }
                    )
                for table in item.marker.tables:
                    if is_content_table_path(table.table_path):
                        content_files_by_table.setdefault(table.table_path, []).append(
                            unit_dir / table.filename
                        )

            type_by_table = {
                defn.table_path: defn for defn in ArtifactTypeDef.get_all().values()
            }
            for table_path in sorted(content_files_by_table):
                defn = type_by_table[table_path]
                self._tables.append_parquet_files(
                    table_path,
                    content_files_by_table[table_path],
                    defn.polars_schema(),
                    key_column="artifact_id",
                    statistics_columns=("artifact_id",),
                    force_stream=True,
                )
                self._notify("phase2_content", table_path)

            if location_rows:
                loc_df = pl.DataFrame(location_rows, schema=ARTIFACT_LOCATIONS_SCHEMA)
                self._tables.append_dataframe(
                    TablePath.ARTIFACT_LOCATIONS.value,
                    loc_df,
                    ARTIFACT_LOCATIONS_SCHEMA,
                    deduplicate_on=("artifact_id", "uri"),
                )
            self._notify("phase2_locations", TablePath.ARTIFACT_LOCATIONS.value)

            # Build artifacts/index by streaming ONLY scalar index columns (no binary payloads).
            index_frames: list[pl.DataFrame] = []
            for table_path in sorted(content_files_by_table):
                defn = type_by_table[table_path]
                for path in content_files_by_table[table_path]:
                    for frame in iter_parquet_frames(
                        str(path),
                        columns=["artifact_id", "origin_step_number", "metadata"],
                    ):
                        if frame.is_empty():
                            continue
                        index_frames.append(
                            frame.with_columns(
                                pl.lit(defn.key).alias("artifact_type")
                            ).select(list(ARTIFACT_INDEX_SCHEMA))
                        )
            if index_frames:
                index_df = pl.concat(index_frames)
                self._tables.append_dataframe(
                    TablePath.ARTIFACT_INDEX.value,
                    index_df,
                    ARTIFACT_INDEX_SCHEMA,
                    deduplicate_on=("artifact_id",),
                )
            self._notify("phase2_index", TablePath.ARTIFACT_INDEX.value)

            # Phase 3: Flat provenance tables (edges, occurrences, context).
            # Skip any unit_id already written to a table so retries after a
            # Phase-3 crash never duplicate provenance rows.
            prov_tables: tuple[tuple[TablePath, dict[str, Any]], ...] = (
                (TablePath.PROVENANCE_EDGES, PROVENANCE_EDGES_SCHEMA),
                (TablePath.PROVENANCE_OCCURRENCES, PROVENANCE_OCCURRENCES_SCHEMA),
                (TablePath.PROVENANCE_CONTEXT, PROVENANCE_CONTEXT_SCHEMA),
            )
            batch_uids = [item.marker.unit_id for item, _ in staged_entries]
            for prov_table, prov_schema in prov_tables:
                existing_uids: set[str] = set()
                dt = self._tables.open_if_exists(prov_table.value)
                if dt is not None and dt.file_uris():
                    existing_uids = set(
                        pl.scan_delta(dt)
                        .filter(pl.col("unit_id").is_in(batch_uids))
                        .select("unit_id")
                        .unique()
                        .collect()["unit_id"]
                        .to_list()
                    )
                paths = [
                    unit_dir / tbl.filename
                    for item, unit_dir in staged_entries
                    if item.marker.unit_id not in existing_uids
                    for tbl in item.marker.tables
                    if tbl.table_path == prov_table.value and tbl.row_count > 0
                ]
                if paths:
                    self._tables.append_parquet_files(
                        prov_table.value,
                        paths,
                        prov_schema,
                        key_column=None,
                        statistics_columns=("unit_id", "step_run_id"),
                    )
            self._notify("phase3_provenance", None)

            # Phase 4: Atomic unit visibility point in orchestration/units.
            # Refuse to settle units for a step already marked terminal (e.g. abandoned).
            target_step_ids = sorted(
                {item.marker.step_run_id for item, _ in staged_entries}
            )
            with self._steps_lock:
                steps_dt = self._steps_tables.open_if_exists(TablePath.STEPS.value)
                if steps_dt is not None and steps_dt.file_uris():
                    latest_steps = (
                        pl.scan_delta(steps_dt)
                        .filter(pl.col("step_run_id").is_in(target_step_ids))
                        .sort("step_run_id", "state_sequence")
                        .group_by("step_run_id")
                        .last()
                        .select("step_run_id", "status")
                        .collect()
                    )
                else:
                    latest_steps = None
            if latest_steps is not None:
                terminal_values = {s.value for s in TERMINAL_STEP_STATUSES}
                for sid, status_val in latest_steps.iter_rows():
                    if status_val in terminal_values:
                        msg = f"Step attempt {sid} is already {status_val}"
                        raise PersistenceIntegrityError(msg)
            now = datetime.now(UTC)
            unit_rows = [
                {
                    "unit_id": item.marker.unit_id,
                    "pipeline_run_id": item.marker.pipeline_run_id,
                    "step_run_id": item.marker.step_run_id,
                    "step_number": item.marker.step_number,
                    "unit_index": item.marker.unit_index,
                    "status": "completed",
                    "match_key": item.marker.match_key,
                    "recipe_digest": item.marker.recipe_digest,
                    "software_digest": item.marker.software_digest,
                    "software_cacheable": item.marker.software_cacheable,
                    "read_beyond_inputs": item.marker.read_beyond_inputs,
                    "reused_from_unit_id": None,
                    "input_roles_json": json.dumps(list(item.marker.input_roles)),
                    "output_roles_json": json.dumps(list(item.marker.output_roles)),
                    "replay_of_unit_id": item.marker.replay_of_unit_id,
                    "error": None,
                    "duration_seconds": item.marker.duration_seconds,
                    "timestamp": now,
                }
                for item, _ in staged_entries
            ]
            written = self._tables.append_dataframe(
                TablePath.UNITS.value,
                pl.DataFrame(unit_rows, schema=UNITS_SCHEMA),
                UNITS_SCHEMA,
                deduplicate_on=("step_run_id", "unit_index"),
            )
            self._notify("phase4_units", TablePath.UNITS.value)

            # Phase 5: Cleanup staging folders (unless preserve_staging=True).
            if not preserve_staging:
                for item, unit_dir in staged_entries:
                    shutil.rmtree(unit_dir, ignore_errors=True)
                    _prune_empty_ancestors(unit_dir.parent, levels=2)
                    if item.input_dir is not None and item.input_dir.exists():
                        shutil.rmtree(item.input_dir, ignore_errors=True)
                        _prune_empty_ancestors(item.input_dir.parent, levels=2)
            self._notify("phase5_cleanup", None)
            return written

    def commit_reused_batch(self, reuses: Sequence[ReusedUnitCommit]) -> int:
        """Commit cache-hit units with copied remapped provenance rows."""
        if not reuses:
            return 0
        with self._lock:
            source_ids = sorted({item.source_unit_id for item in reuses})
            edges_all = (
                self.scan_table(TablePath.PROVENANCE_EDGES)
                .filter(pl.col("unit_id").is_in(source_ids))
                .collect()
            )
            outputs_all = (
                self.scan_table(TablePath.PROVENANCE_OCCURRENCES)
                .filter(
                    pl.col("unit_id").is_in(source_ids)
                    & pl.col("kind").is_in(["output", "support"])
                )
                .collect()
            )
            edges_by_unit = (
                edges_all.partition_by("unit_id", as_dict=True)
                if not edges_all.is_empty()
                else {}
            )
            outputs_by_unit = (
                outputs_all.partition_by("unit_id", as_dict=True)
                if not outputs_all.is_empty()
                else {}
            )
            empty_edges = pl.DataFrame(schema=PROVENANCE_EDGES_SCHEMA)
            empty_occ = pl.DataFrame(schema=PROVENANCE_OCCURRENCES_SCHEMA)

            edge_frames: list[pl.DataFrame] = []
            occ_frames: list[pl.DataFrame] = []
            ctx_frames: list[pl.DataFrame] = []
            for item in reuses:
                src_edges = edges_by_unit.get((item.source_unit_id,), empty_edges)
                src_outputs = outputs_by_unit.get((item.source_unit_id,), empty_occ)
                edges_df, occ_df, ctx_df = remap_reused_provenance(
                    source_edges=src_edges,
                    source_outputs=src_outputs,
                    target_unit_id=item.unit_id,
                    target_step_run_id=item.step_run_id,
                    target_boundary=item.target_boundary,
                    target_assignment_id=item.assignment_id,
                    key_remap=item.key_remap,
                )
                if not edges_df.is_empty():
                    edge_frames.append(edges_df)
                if not occ_df.is_empty():
                    occ_frames.append(occ_df)
                if not ctx_df.is_empty():
                    ctx_frames.append(ctx_df)

            if edge_frames:
                self._tables.append_dataframe(
                    TablePath.PROVENANCE_EDGES.value,
                    pl.concat(edge_frames),
                    PROVENANCE_EDGES_SCHEMA,
                )
            if occ_frames:
                self._tables.append_dataframe(
                    TablePath.PROVENANCE_OCCURRENCES.value,
                    pl.concat(occ_frames),
                    PROVENANCE_OCCURRENCES_SCHEMA,
                )
            if ctx_frames:
                self._tables.append_dataframe(
                    TablePath.PROVENANCE_CONTEXT.value,
                    pl.concat(ctx_frames),
                    PROVENANCE_CONTEXT_SCHEMA,
                )
            self._notify("phase3_provenance", None)

            now = datetime.now(UTC)
            unit_rows = [
                {
                    "unit_id": item.unit_id,
                    "pipeline_run_id": item.pipeline_run_id,
                    "step_run_id": item.step_run_id,
                    "step_number": item.step_number,
                    "unit_index": item.unit_index,
                    "status": "reused",
                    "match_key": item.match_key,
                    "recipe_digest": item.recipe_digest,
                    "software_digest": item.software_digest,
                    "software_cacheable": item.software_cacheable,
                    "read_beyond_inputs": False,
                    "reused_from_unit_id": item.source_unit_id,
                    "input_roles_json": json.dumps(list(item.input_roles)),
                    "output_roles_json": json.dumps(list(item.output_roles)),
                    "replay_of_unit_id": item.replay_of_unit_id,
                    "error": None,
                    "duration_seconds": item.duration_seconds,
                    "timestamp": now,
                }
                for item in reuses
            ]
            written = self._tables.append_dataframe(
                TablePath.UNITS.value,
                pl.DataFrame(unit_rows, schema=UNITS_SCHEMA),
                UNITS_SCHEMA,
                deduplicate_on=("unit_id",),
            )
            self._notify("phase4_units", TablePath.UNITS.value)
            return written

    def commit_failed_or_cancelled_units(
        self,
        units: Sequence[FailedUnitCommit],
        *,
        preserve_staging: bool = False,
    ) -> int:
        """Persist failed/cancelled units (including failed inputs for replay)."""
        if not units:
            return 0
        with self._lock:
            self._persist_failed_unit_inputs(units)
            occ_frames: list[pl.DataFrame] = []
            ctx_frames: list[pl.DataFrame] = []
            for item in units:
                if item.boundary is not None and item.assignment_id is not None:
                    _, occ_df, ctx_df = projection_to_frames(
                        item.boundary,
                        unit_id=item.unit_id,
                        step_run_id=item.step_run_id,
                        assignment_id=item.assignment_id,
                        inputs_only=True,
                    )
                    if not occ_df.is_empty():
                        occ_frames.append(occ_df)
                    if not ctx_df.is_empty():
                        ctx_frames.append(ctx_df)
            if occ_frames:
                self._tables.append_dataframe(
                    TablePath.PROVENANCE_OCCURRENCES.value,
                    pl.concat(occ_frames),
                    PROVENANCE_OCCURRENCES_SCHEMA,
                )
            if ctx_frames:
                self._tables.append_dataframe(
                    TablePath.PROVENANCE_CONTEXT.value,
                    pl.concat(ctx_frames),
                    PROVENANCE_CONTEXT_SCHEMA,
                )
            now = datetime.now(UTC)
            unit_rows = [
                {
                    "unit_id": item.unit_id,
                    "pipeline_run_id": item.pipeline_run_id,
                    "step_run_id": item.step_run_id,
                    "step_number": item.step_number,
                    "unit_index": item.unit_index,
                    "status": item.status,
                    "match_key": item.match_key,
                    "recipe_digest": item.recipe_digest,
                    "software_digest": item.software_digest,
                    "software_cacheable": item.software_cacheable,
                    "read_beyond_inputs": item.read_beyond_inputs,
                    "reused_from_unit_id": item.reused_from_unit_id,
                    "input_roles_json": json.dumps(list(item.input_roles)),
                    "output_roles_json": json.dumps(list(item.output_roles)),
                    "replay_of_unit_id": item.replay_of_unit_id,
                    "error": item.error,
                    "duration_seconds": item.duration_seconds,
                    "timestamp": now,
                }
                for item in units
            ]
            written = self._tables.append_dataframe(
                TablePath.UNITS.value,
                pl.DataFrame(unit_rows, schema=UNITS_SCHEMA),
                UNITS_SCHEMA,
                deduplicate_on=("unit_id",),
            )
            if not preserve_staging:
                for item in units:
                    if item.input_dir is not None and item.input_dir.exists():
                        shutil.rmtree(item.input_dir, ignore_errors=True)
                        _prune_empty_ancestors(item.input_dir.parent, levels=2)
            return written

    def _persist_failed_unit_inputs(self, units: Sequence[FailedUnitCommit]) -> None:
        """Ensure in-memory inputs of failed units exist in content/index tables for replay."""
        by_id: dict[str, Artifact] = {}
        for item in units:
            if item.status != "failed" or not item.artifacts:
                continue
            for artifact in item.artifacts.values():
                if artifact.artifact_id is not None:
                    by_id.setdefault(artifact.artifact_id, artifact)
        self._persist_artifact_mapping(by_id)

    def _persist_artifact_mapping(self, by_id: Mapping[str, Artifact]) -> None:
        """Persist any in-memory artifacts absent from artifacts/index."""
        if not by_id:
            return
        existing = set(
            self.scan_table(TablePath.ARTIFACT_INDEX)
            .filter(pl.col("artifact_id").is_in(sorted(by_id)))
            .select("artifact_id")
            .collect()["artifact_id"]
            .to_list()
        )
        missing = {aid: art for aid, art in by_id.items() if aid not in existing}
        if not missing:
            return
        self.create_type_tables()
        from tempfile import TemporaryDirectory

        location_rows: list[dict[str, str]] = []
        with TemporaryDirectory(prefix="artisan-failed-inputs-") as tmp:
            scratch = Path(tmp)
            for aid, art in sorted(missing.items()):
                if not art.EXTERNALLY_BACKED:
                    continue
                src = art._managed_location
                if not isinstance(src, str) or not src:
                    continue
                copy_path = scratch / f"carrier-{aid}"
                with open_external(src, self.fs) as stream, copy_path.open("xb") as dst:
                    digest, size = compute_stream_digest(stream, destination=dst)
                carrier = ManagedCarrier(digest=digest, size_bytes=size)
                dest = uri_join(self.files_root, carrier.relative_path)
                publish_immutable_file(
                    self.fs, dest, str(copy_path), source_fs=LocalFileSystem()
                )
                location_rows.append({"artifact_id": aid, "uri": dest})

        by_type: dict[str, list[Artifact]] = {}
        for art in missing.values():
            by_type.setdefault(art.artifact_type, []).append(art)
        index_rows: list[dict[str, Any]] = []
        for kind, arts in sorted(by_type.items()):
            defn = ArtifactTypeDef.get(kind)
            rows = [a.to_row() for a in arts]
            frame = pl.DataFrame(rows, schema=defn.polars_schema())
            self._tables.append_dataframe(
                defn.table_path,
                frame,
                defn.polars_schema(),
                deduplicate_on=("artifact_id",),
            )
            for row in rows:
                index_rows.append(
                    {
                        "artifact_id": row["artifact_id"],
                        "artifact_type": kind,
                        "origin_step_number": row["origin_step_number"],
                        "metadata": row["metadata"],
                    }
                )
        if location_rows:
            self._tables.append_dataframe(
                TablePath.ARTIFACT_LOCATIONS.value,
                pl.DataFrame(location_rows, schema=ARTIFACT_LOCATIONS_SCHEMA),
                ARTIFACT_LOCATIONS_SCHEMA,
                deduplicate_on=("artifact_id", "uri"),
            )
        if index_rows:
            self._tables.append_dataframe(
                TablePath.ARTIFACT_INDEX.value,
                pl.DataFrame(index_rows, schema=ARTIFACT_INDEX_SCHEMA),
                ARTIFACT_INDEX_SCHEMA,
                deduplicate_on=("artifact_id",),
            )

    def gc(self, *, vacuum: bool = False, dry_run: bool = False) -> GCReport:
        """Sweep unreferenced provenance, artifact rows, carriers, and temp files.

        Protects artifacts referenced by completed, reused, AND failed units so
        failed units remain replayable. Refuses to run while any step is pending
        or running.

        Args:
            vacuum: When True and ``dry_run`` is False, vacuum Delta tables
                after rewriting them.
            dry_run: When True, compute exact removal counts without mutating
                Delta tables, deleting files, or requiring a writer lock.

        Returns:
            ``GCReport`` detailing rows and files removed (or eligible for
            removal when ``dry_run=True``).

        Raises:
            StoreIntegrityError: When ``dry_run`` is False without an active
                writer lock, or when pending or running steps exist.
        """
        if not dry_run and not self.holds_writer_lock:
            msg = "Store garbage collection requires an active writer lock"
            raise StoreIntegrityError(msg)
        with self._lock:
            steps_df = self.scan_table(TablePath.STEPS).collect()
            if not steps_df.is_empty():
                latest = steps_df.sort("state_sequence").group_by("step_run_id").last()
                active = latest.filter(
                    pl.col("status").is_in(
                        [StepStatus.PENDING.value, StepStatus.RUNNING.value]
                    )
                )
                if not active.is_empty():
                    msg = (
                        "Cannot garbage-collect store while pending or running "
                        "steps exist"
                    )
                    raise StoreIntegrityError(msg)

            units_df = self.scan_table(TablePath.UNITS).collect()
            protected_unit_ids = set(
                units_df.filter(
                    pl.col("status").is_in(["completed", "reused", "failed"])
                )["unit_id"].to_list()
            )

            removed_prov = 0
            kept_occurrences: pl.DataFrame | None = None
            for table, schema in (
                (TablePath.PROVENANCE_EDGES, PROVENANCE_EDGES_SCHEMA),
                (TablePath.PROVENANCE_OCCURRENCES, PROVENANCE_OCCURRENCES_SCHEMA),
                (TablePath.PROVENANCE_CONTEXT, PROVENANCE_CONTEXT_SCHEMA),
            ):
                df = self.scan_table(table).collect()
                if df.is_empty():
                    continue
                kept = df.filter(pl.col("unit_id").is_in(list(protected_unit_ids)))
                if table == TablePath.PROVENANCE_OCCURRENCES:
                    kept_occurrences = kept
                dropped = df.height - kept.height
                if dropped > 0:
                    if not dry_run:
                        self._overwrite_table(table.value, kept, schema)
                    removed_prov += dropped

            protected_artifact_ids = (
                set(kept_occurrences["artifact_id"].to_list())
                if kept_occurrences is not None
                else set()
            )

            removed_art = 0
            kept_locations: pl.DataFrame | None = None
            artifact_tables: list[tuple[str, dict[str, Any]]] = [
                (TablePath.ARTIFACT_INDEX.value, ARTIFACT_INDEX_SCHEMA),
                (TablePath.ARTIFACT_LOCATIONS.value, ARTIFACT_LOCATIONS_SCHEMA),
            ]
            for path in self._discover_content_tables():
                artifact_tables.append((path, get_physical_schema_for_path(path)))

            for path, schema in artifact_tables:
                df = self.scan_table(path).collect()
                if df.is_empty():
                    continue
                kept = df.filter(
                    pl.col("artifact_id").is_in(list(protected_artifact_ids))
                )
                if path == TablePath.ARTIFACT_LOCATIONS.value:
                    kept_locations = kept
                dropped = df.height - kept.height
                if dropped > 0:
                    if not dry_run:
                        self._overwrite_table(path, kept, schema)
                    removed_art += dropped

            # Sweep unreferenced carrier files under files_root/carriers and stray .tmp-* files.
            kept_uris = (
                {
                    os.path.realpath(str(self.fs._strip_protocol(u)))
                    for u in kept_locations["uri"].to_list()
                }
                if kept_locations is not None
                else set()
            )
            removed_carriers = 0
            removed_temps = 0
            files_dir = Path(str(self.fs._strip_protocol(self.files_root)))
            carriers_dir = files_dir / "carriers"
            if files_dir.is_dir():
                for fpath in list(files_dir.rglob("*")):
                    if not fpath.is_file():
                        continue
                    if is_publication_temporary(fpath.name):
                        if not dry_run:
                            fpath.unlink(missing_ok=True)
                        removed_temps += 1
            if carriers_dir.is_dir():
                for fpath in list(carriers_dir.rglob("*")):
                    if not fpath.is_file() or is_publication_temporary(fpath.name):
                        continue
                    if os.path.realpath(str(fpath)) not in kept_uris:
                        if not dry_run:
                            fpath.unlink(missing_ok=True)
                        removed_carriers += 1

            vacuumed: list[str] = []
            if vacuum and not dry_run:
                all_tables = [
                    t.value for t in FRAMEWORK_SCHEMAS
                ] + self._discover_content_tables()
                for path in sorted(set(all_tables)):
                    dt = self.open_table(path)
                    if dt is not None:
                        dt.vacuum(
                            retention_hours=0,
                            enforce_retention_duration=False,
                            dry_run=False,
                        )
                        dt.update_incremental()
                        vacuumed.append(path)

            return GCReport(
                removed_provenance_rows=removed_prov,
                removed_artifact_rows=removed_art,
                removed_carrier_files=removed_carriers,
                removed_temp_files=removed_temps,
                vacuumed_tables=tuple(vacuumed),
            )

    def _overwrite_table(
        self, table_path: str, frame: pl.DataFrame, schema: Mapping[str, Any]
    ) -> None:
        dt = self._tables.ensure_table(table_path, schema)
        arrow_schema = polars_to_delta_arrow_schema(schema)
        write_deltalake(
            dt,
            frame_to_delta_arrow(frame, arrow_schema),
            mode="overwrite",
            commit_properties=CommitProperties(max_commit_retries=0),
        )
        dt.update_incremental()
        dt.create_checkpoint()


def _prune_empty_ancestors(directory: Path, *, levels: int) -> None:
    current = directory
    for _ in range(levels):
        try:
            current.rmdir()
        except OSError:
            break
        current = current.parent
