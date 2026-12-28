"""Read content-addressed artifacts from Delta tables."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from functools import partial
from typing import TYPE_CHECKING, Any, cast

import polars as pl
from fsspec import AbstractFileSystem

from artisan.errors import ArtifactIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.storage.core.artifact_hydration import hydrate_artifact_row
from artisan.storage.core.fixed_store_view import FixedStoreView, about_artifacts
from artisan.storage.core.provenance_store import ProvenanceStore
from artisan.storage.core.store_read_scope import (
    active_query_view,
    bind_store_reads,
    require_query_view,
    with_read_scope,
)
from artisan.storage.core.unit_filesystem import UnitFileSystem

if TYPE_CHECKING:
    from artisan.storage.core.query_view import QueryScope, QueryView

# How many whole rows are held at once to check the names of artifacts.
_CHECKED_ROWS = 1000


class ArtifactStore:
    """Query artifacts stored in Delta Lake tables.

    A curator's unit can be reused only if its queries name nothing but its own
    inputs. The methods that take artifact IDs decide that by their IDs. Everything
    else that this class offers counts as a wider read.
    """

    def __init__(
        self,
        base_path: str,
        *,
        fs: AbstractFileSystem | None = None,
        storage_options: dict[str, str] | None = None,
        files_root: str | None = None,
        _view: QueryView | None = None,
        _read_scope: QueryScope | None = None,
    ) -> None:
        """Initialize with the Delta Lake root directory.

        Args:
            base_path: Root URI/path containing artifact and framework
                Delta tables (e.g. ``file_refs/``, ``csvs/``,
                ``artifact_index/``).
            fs: Filesystem implementation (LocalFileSystem, S3FileSystem,
                etc.). Defaults to ``LocalFileSystem()`` when None.
            storage_options: Credentials/config passed to delta-rs calls.
            files_root: Root URI/path for Artisan-managed external files.
                Defaults to the sibling ``files`` directory for local stores;
                nonlocal stores require an explicit root.
        """
        if fs is None:
            from fsspec.implementations.local import LocalFileSystem

            fs = LocalFileSystem()
        self._base_path = base_path
        self._fs = fs
        self._storage_options = storage_options or {}
        self._provenance: ProvenanceStore | None = None
        self._unit_fs: UnitFileSystem | None = None
        self._read_scope, self._files_root = bind_store_reads(
            base_path,
            fs,
            self._storage_options,
            files_root=files_root,
            view=_view,
            scope=_read_scope,
            reader="artifact",
        )
        self._fixed_view = _view

    @property
    def _view(self) -> QueryView | None:
        return active_query_view(self._fixed_view, self._read_scope)

    def _scan(self, table: str | TablePath) -> pl.LazyFrame:
        return require_query_view(self._fixed_view, self._read_scope).scan(table)

    def _artifact_edges(self, *, direct: bool) -> pl.LazyFrame:
        view = require_query_view(self._fixed_view, self._read_scope)
        return view.artifact_edges(direct=direct)

    def _note_wider_read(self) -> None:
        if isinstance(self._fixed_view, FixedStoreView):
            self._fixed_view.note_wider_read()

    @property
    def read_beyond_inputs(self) -> bool:
        """Whether a curator's unit asked about anything but its own inputs."""
        view = self._fixed_view
        return isinstance(view, FixedStoreView) and view.read_beyond_inputs

    @property
    def base_path(self) -> str:
        """Root URI/path for Delta Lake tables."""
        self._note_wider_read()
        return self._base_path

    @property
    def files_root(self) -> str | None:
        """Root URI/path for Artisan-managed external files.

        For a curator's unit this is an empty directory of its own. The files that
        its result names are captured before the directory is removed.
        """
        if self._unit_fs is not None:
            return self._unit_fs.files_root
        self._note_wider_read()
        return self._files_root

    @property
    def provenance(self) -> ProvenanceStore:
        """Lazy-initialized provenance store for graph queries."""
        if self._provenance is None:
            self._provenance = ProvenanceStore(
                self._base_path,
                fs=self._fs,
                storage_options=self._storage_options,
                files_root=self._files_root,
                _view=self._fixed_view,
                _read_scope=self._read_scope,
            )
        return self._provenance

    @property
    def filesystem(self) -> AbstractFileSystem:
        """Return the configured filesystem used for artifact I/O.

        A curator's unit reads the files of its inputs through it from verified
        copies. Any other use counts as a wider read.
        """
        if self._unit_fs is not None:
            return cast("AbstractFileSystem", self._unit_fs)
        if isinstance(self._view, FixedStoreView):
            self._view.note_wider_read()
        return self._fs

    @contextmanager
    def _unit_files(self, directory: str) -> Iterator[None]:
        """Give a curator's unit its own ``files_root``, and check what it reads.

        Raises:
            ArtifactIntegrityError: If a file of an input was not as recorded.
        """
        assert isinstance(self._view, FixedStoreView)
        self._unit_fs = UnitFileSystem(self._view, self._fs, directory)
        try:
            yield
        finally:
            self._unit_fs.close()

    @with_read_scope
    @about_artifacts
    def get_artifact(
        self,
        artifact_id: str,
        artifact_type: str | None = None,
        *,
        hydrate: bool = True,
    ) -> Artifact | None:
        """Retrieve a single artifact by its content-addressed ID.

        Args:
            artifact_id: Content-addressed artifact identifier.
            artifact_type: Expected type, checked against the artifact index.
            hydrate: If True, load content fields and verify external bytes.
                If False, return a minimal model with only the ID and
                type populated.

        Returns:
            Typed artifact model, or None if the ID is not found in
            the index.

        Raises:
            ArtifactIntegrityError: If the indexed type conflicts with the
                expected type, persisted content is missing or invalid, or an
                external artifact has no readable location with matching content.
        """
        stored_type = self.get_artifact_type(artifact_id)
        if stored_type is None:
            return None
        if artifact_type is not None and artifact_type != stored_type:
            msg = (
                f"Artifact {artifact_id} is indexed as {stored_type!r}, "
                f"not {artifact_type!r}"
            )
            raise ArtifactIntegrityError(msg)
        artifact_type = stored_type

        if not hydrate:
            model_cls = ArtifactTypeDef.get_model(artifact_type)
            return cast(
                "Artifact",
                model_cls(artifact_id=artifact_id, artifact_type=artifact_type),
            )

        row = self._read_rows(artifact_type, [artifact_id]).row(0, named=True)
        model_cls = ArtifactTypeDef.get_model(artifact_type)
        return hydrate_artifact_row(
            model_cls,
            self._as_supplied(row),
            location_uris=self._location_uris,
            fs=self._fs,
            files_root=self._files_root,
        )

    def _read_rows(self, artifact_type: str, artifact_ids: list[str]) -> pl.DataFrame:
        """Read the content rows of the artifacts that have this type.

        Raises:
            ArtifactIntegrityError: If the index lists an artifact without a row.
        """
        rows = (
            self._scan(ArtifactTypeDef.get_table_path(artifact_type))
            .filter(pl.col("artifact_id").is_in(artifact_ids))
            .collect()
        )
        absent = set(artifact_ids).difference(rows["artifact_id"])
        if absent:
            lost = (
                self._scan(TablePath.ARTIFACT_INDEX)
                .filter(
                    pl.col("artifact_id").is_in(absent),
                    pl.col("artifact_type") == artifact_type,
                )
                .collect()
            )
            if not lost.is_empty():
                msg = (
                    f"The content of {artifact_type} artifact "
                    f"{lost['artifact_id'][0]} is missing from the store"
                )
                raise ArtifactIntegrityError(msg)
        return rows

    def _as_supplied(self, row: dict[str, Any]) -> dict[str, Any]:
        """Leave out the origin step for a curator's unit, as for any other unit."""
        view = self._view
        if isinstance(view, FixedStoreView) and view.unit_inputs is not None:
            return {**row, "origin_step_number": None}
        return row

    @with_read_scope
    @about_artifacts
    def get_artifacts_by_type(
        self,
        artifact_ids: list[str],
        artifact_type: str,
    ) -> dict[str, Artifact]:
        """Bulk-load artifacts of one type in a single Delta scan.

        Args:
            artifact_ids: Artifact IDs to load. An empty list returns
                an empty dict immediately without scanning.
            artifact_type: Determines which content table to scan.

        Returns:
            Mapping of artifact ID to typed model. IDs that the index does not
            list with this type are silently omitted.

        Raises:
            ArtifactIntegrityError: If persisted content is missing or invalid, or
                an external artifact has no readable location with matching content.
        """
        if not artifact_ids:
            return {}

        return self._hydrate_rows(
            artifact_type, self._read_rows(artifact_type, artifact_ids)
        )

    def _hydrate_rows(
        self,
        artifact_type: str,
        rows: pl.DataFrame,
        locations: pl.DataFrame | None = None,
    ) -> dict[str, Artifact]:
        """Hydrate committed or staged rows through the same integrity boundary."""
        model_cls = ArtifactTypeDef.get_model(artifact_type)
        artifacts: dict[str, Artifact] = {}
        location_uris = partial(self._location_uris, candidate_locations=locations)
        for row in rows.iter_rows(named=True):
            artifact = hydrate_artifact_row(
                model_cls,
                self._as_supplied(row),
                location_uris=location_uris,
                fs=self._fs,
                files_root=self._files_root,
            )
            assert artifact.artifact_id is not None
            artifacts[artifact.artifact_id] = artifact

        return artifacts

    @about_artifacts
    def _ingest_file_descriptors(self, artifact_ids: list[str]) -> dict[str, Artifact]:
        """Resolve framework ingestion inputs without exposing untracked carriers.

        IngestFiles owns the subsequent verified capture and supported filesystem
        read scope. Ordinary artifact hydration still counts as a wider read.
        """
        if not isinstance(self._view, FixedStoreView):
            msg = "Captured ingestion requires a fixed store view"
            raise ValueError(msg)
        rows = (
            self._scan(ArtifactTypeDef.get_table_path("file_ref"))
            .filter(pl.col("artifact_id").is_in(artifact_ids))
            .collect()
        )
        return {
            row["artifact_id"]: FileRefArtifact.from_row(row)
            for row in rows.iter_rows(named=True)
        }

    @with_read_scope
    @about_artifacts
    def artifact_exists(self, artifact_id: str) -> bool:
        """Check whether an artifact exists via the artifact_index.

        Args:
            artifact_id: Content-addressed ID to look up.
        """
        return self.get_artifact_type(artifact_id) is not None

    @with_read_scope
    @about_artifacts
    def get_artifact_type(self, artifact_id: str) -> str | None:
        """Look up the type string for an artifact from the index.

        Args:
            artifact_id: Content-addressed ID to look up.

        Returns:
            Artifact type string, or None if not in the index.
        """
        result = (
            self._scan(TablePath.ARTIFACT_INDEX)
            .filter(pl.col("artifact_id") == artifact_id)
            .select("artifact_type")
            .collect()
        )

        if result.is_empty():
            return None

        stored_types = set(result["artifact_type"].to_list())
        if len(stored_types) != 1:
            msg = (
                f"Artifact {artifact_id} has contradictory index types {stored_types!r}"
            )
            raise ArtifactIntegrityError(msg)
        return cast("str", next(iter(stored_types)))

    @with_read_scope
    @about_artifacts
    def load_type_map(self, artifact_ids: list[str]) -> dict[str, str]:
        """Bulk-load and validate unique type assignments for artifact IDs."""
        if not artifact_ids:
            return {}
        result = (
            self._scan(TablePath.ARTIFACT_INDEX)
            .filter(pl.col("artifact_id").is_in(artifact_ids))
            .select(["artifact_id", "artifact_type"])
            .collect()
        )
        type_map: dict[str, str] = {}
        for artifact_id, artifact_type in result.iter_rows():
            previous = type_map.setdefault(artifact_id, artifact_type)
            if previous != artifact_type:
                msg = (
                    f"Artifact {artifact_id} has contradictory index types "
                    f"{previous!r} and {artifact_type!r}"
                )
                raise ArtifactIntegrityError(msg)
        return type_map

    def _location_uris(
        self, artifact_id: str, candidate_locations: pl.DataFrame | None = None
    ) -> list[str]:
        if isinstance(self._view, FixedStoreView):
            self._view.note_wider_read()
        rows = (
            self._scan(TablePath.ARTIFACT_LOCATIONS)
            if candidate_locations is None
            else candidate_locations.lazy()
        )
        return (
            rows.filter(pl.col("artifact_id") == artifact_id)
            .select("uri")
            .collect()["uri"]
            .to_list()
        )

    @with_read_scope
    def capture_associated(
        self, requests: Mapping[str, tuple[str, ...]]
    ) -> dict[tuple[str, str], tuple[str, ...]]:
        """Freeze direct association IDs at one logical-commit visibility boundary.

        Args:
            requests: Primary artifact IDs mapped to declared associated types.

        Returns:
            Exact sorted membership for every requested primary/type pair,
            including explicit empty tuples.
        """
        pairs = {
            (primary, kind) for primary, kinds in requests.items() for kind in kinds
        }
        if not pairs:
            return {}
        edges = (
            self._artifact_edges(direct=True)
            .filter(
                pl.col("source_artifact_id").is_in(sorted(requests)),
                pl.col("target_artifact_type").is_in(
                    sorted({kind for _, kind in pairs})
                ),
            )
            .select("source_artifact_id", "target_artifact_type", "target_artifact_id")
            .collect()
        )
        captured: dict[tuple[str, str], set[str]] = {pair: set() for pair in pairs}
        for primary, kind, target in edges.iter_rows():
            if (primary, kind) in captured:
                captured[(primary, kind)].add(target)
        return {pair: tuple(sorted(captured[pair])) for pair in sorted(captured)}

    @with_read_scope
    def get_associated(
        self,
        artifact_ids: set[str],
        associated_type: str,
    ) -> dict[str, list[Artifact]]:
        """Load direct descendant artifacts of a specific type.

        Find provenance edges from each source to descendants matching
        ``associated_type``, then bulk-load and return the hydrated
        artifact models.

        Args:
            artifact_ids: Source artifact IDs to find associations for.
                An empty set returns immediately.
            associated_type: Only include descendants of this artifact
                type (e.g. ``"metric"``).

        Returns:
            Mapping of source artifact ID to its associated artifacts.
            Sources with no matching descendants are omitted.
        """
        if not artifact_ids:
            return {}

        descendant_map = self.provenance.get_direct_descendants(
            artifact_ids, target_artifact_type=associated_type
        )
        if not descendant_map:
            return {}

        all_target_ids = [tid for tids in descendant_map.values() for tid in tids]
        loaded = self.get_artifacts_by_type(all_target_ids, associated_type)

        result: dict[str, list[Artifact]] = {}
        for source_id, target_ids in descendant_map.items():
            artifacts = [loaded[tid] for tid in target_ids if tid in loaded]
            if artifacts:
                result[source_id] = artifacts
        return result

    @with_read_scope
    @about_artifacts
    def load_metrics_df(self, artifact_ids: list[str]) -> pl.DataFrame:
        """Load metric artifacts as a two-column DataFrame.

        Args:
            artifact_ids: Metric artifact IDs to load. An empty list
                returns the empty schema immediately.

        Returns:
            DataFrame with columns ``[artifact_id, content]``. The
            ``content`` column is raw ``Binary``; the caller is
            responsible for JSON decoding. Empty with correct schema
            when no metrics are found.

        Raises:
            ArtifactIntegrityError: If a stored metric is missing or does not match
                its ID.
        """
        if not artifact_ids:
            return pl.DataFrame(schema={"artifact_id": pl.String, "content": pl.Binary})
        rows = self._read_rows("metric", artifact_ids)
        self._check_ids("metric", rows)
        return rows.select("artifact_id", "content")

    def _check_ids(self, artifact_type: str, rows: pl.DataFrame) -> None:
        """Refuse rows whose content, name or metadata does not match their ID."""
        model_cls = cast("type[Artifact]", ArtifactTypeDef.get_model(artifact_type))
        for row in rows.iter_rows(named=True):
            model_cls.from_row(row)

    def _check_names(self, artifact_type: str, artifact_ids: list[str]) -> None:
        """Check the rows that a curator's unit reads beyond its own inputs.

        The rows of its inputs are checked before its result is accepted.
        """
        view = self._view
        if not isinstance(view, FixedStoreView) or view.unit_inputs is None:
            return
        others = sorted(set(artifact_ids) - view.unit_inputs)
        for start in range(0, len(others), _CHECKED_ROWS):
            rows = self._read_rows(artifact_type, others[start : start + _CHECKED_ROWS])
            self._check_ids(artifact_type, rows)

    @with_read_scope
    @about_artifacts
    def load_original_names(self, artifact_ids: list[str]) -> dict[str, str]:
        """Bulk-load ``original_name`` values for the given artifact IDs.

        Used by name-based input pairing (``GroupByStrategy.NAME``) to
        obtain the source filenames needed for stem matching. Two-phase
        lookup: an index scan resolves each artifact's type, then per-type
        content tables are scanned with an ``is_in`` filter to fetch
        ``(artifact_id, original_name)`` pairs.

        Types whose schema does not declare ``original_name`` are skipped
        silently. Artifacts whose row exists but whose ``original_name``
        is ``None`` are also omitted.

        Args:
            artifact_ids: IDs to look up. An empty list returns ``{}``
                immediately without scanning.

        Returns:
            Mapping of artifact ID to ``original_name``. IDs missing
            from the index, missing from their content table, or with a
            null ``original_name`` are omitted.

        Raises:
            ArtifactIntegrityError: If a curator asks for the name of an artifact
                whose stored row is missing or does not match its ID.
        """
        if not artifact_ids:
            return {}

        type_map = self.provenance.load_type_map(artifact_ids)
        if not type_map:
            return {}

        ids_by_type: dict[str, list[str]] = {}
        for artifact_id, artifact_type in type_map.items():
            ids_by_type.setdefault(artifact_type, []).append(artifact_id)

        names: dict[str, str] = {}
        for artifact_type, ids in ids_by_type.items():
            schema = ArtifactTypeDef.get_schema(artifact_type)
            if "original_name" not in schema:
                continue

            self._check_names(artifact_type, ids)
            df = (
                self._scan(ArtifactTypeDef.get_table_path(artifact_type))
                .filter(pl.col("artifact_id").is_in(ids))
                .select(["artifact_id", "original_name"])
                .collect()
            )

            for row in df.iter_rows(named=True):
                name = row["original_name"]
                if name:
                    names[row["artifact_id"]] = name

        return names
