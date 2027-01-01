"""Read operations for provenance and artifact-metadata Delta tables.

Groups the provenance-related query methods in a focused class: edge
loading, step/type maps, and ancestor/descendant lookups.
"""

from __future__ import annotations

import os
from collections.abc import Collection, Sequence
from typing import TYPE_CHECKING, Any, cast

import polars as pl
from fsspec import AbstractFileSystem

from artisan.schemas.enums import TablePath
from artisan.storage.core.fixed_store_view import FixedStoreView, about_artifacts
from artisan.storage.core.store_read_scope import (
    active_query_view,
    bind_store_reads,
    require_query_view,
    with_read_scope,
)

if TYPE_CHECKING:
    from artisan.storage.core.accepted_lineage import AcceptedLineage
    from artisan.storage.core.query_view import QueryScope, QueryView


class ProvenanceStore:
    """Query provenance edges and artifact metadata from Delta Lake.

    Provides all provenance graph queries and artifact-metadata lookups
    (step numbers, types, IDs-by-type) without access to artifact content
    tables. Use ``ArtifactStore.provenance`` for the standard access path.
    For a curator's unit, every query counts as a wider read than its inputs,
    except the types of the artifacts that it names.
    """

    def __init__(
        self,
        base_path: str | os.PathLike[str],
        *,
        fs: AbstractFileSystem,
        storage_options: dict[str, str] | None = None,
        files_root: str | os.PathLike[str] | None = None,
        _view: QueryView | None = None,
        _read_scope: QueryScope | None = None,
    ) -> None:
        """Initialize with the Delta Lake root directory.

        Args:
            base_path: Root URI/path containing Delta tables.
            fs: Filesystem implementation (LocalFileSystem, S3FileSystem, etc.).
            storage_options: Credentials/config passed to delta-rs calls.
            files_root: Managed carrier root. Local stores default to the sibling
                ``files`` directory; nonlocal stores require an explicit root.
        """
        resolved_base = os.fspath(base_path)
        resolved_files = None if files_root is None else os.fspath(files_root)
        self._base_path = resolved_base
        self._fs = fs
        self._storage_options = storage_options or {}
        self._read_scope, self._files_root = bind_store_reads(
            resolved_base,
            fs,
            self._storage_options,
            files_root=resolved_files,
            view=_view,
            scope=_read_scope,
            reader="provenance",
        )
        self._fixed_view = _view

    @property
    def _view(self) -> QueryView | None:
        return active_query_view(self._fixed_view, self._read_scope)

    def _note_wider_read(self) -> None:
        if isinstance(self._fixed_view, FixedStoreView):
            self._fixed_view.note_wider_read()

    @property
    def base_path(self) -> str:
        """Root URI/path for Delta Lake tables."""
        self._note_wider_read()
        return self._base_path

    @property
    def files_root(self) -> str | None:
        """Root URI/path for Artisan-managed external files."""
        self._note_wider_read()
        return self._files_root

    def _scan(self, table: str | TablePath) -> pl.LazyFrame:
        return require_query_view(self._fixed_view, self._read_scope).scan(table)

    def _artifact_edges(self, *, direct: bool) -> pl.LazyFrame:
        view = require_query_view(self._fixed_view, self._read_scope)
        return view.artifact_edges(direct=direct)

    def _build_adjacency(
        self, key_index: int, value_index: int
    ) -> dict[str, list[str]]:
        """Build an adjacency map from provenance edges.

        Args:
            key_index: Column index to use as dict keys (0=source, 1=target).
            value_index: Column index to use as dict values (0=source, 1=target).

        Returns:
            Adjacency mapping. Empty dict when no visible edges exist.
        """
        result = (
            self._artifact_edges(direct=False)
            .select(["source_artifact_id", "target_artifact_id"])
            .unique()
            .collect()
        )

        if result.is_empty():
            return {}

        adj: dict[str, list[str]] = {}
        for row in result.iter_rows():
            adj.setdefault(row[key_index], []).append(row[value_index])
        return adj

    @with_read_scope
    def load_backward_map(self) -> dict[str, list[str]]:
        """Load the full backward provenance map in one Delta scan.

        Returns:
            Mapping of target artifact ID to its source (ancestor) IDs.
            Empty dict when no visible edges exist.
        """
        return self._build_adjacency(key_index=1, value_index=0)

    @with_read_scope
    def load_forward_map(self) -> dict[str, list[str]]:
        """Load the full forward provenance map in one Delta scan.

        Returns:
            Mapping of source artifact ID to its descendant (target)
            IDs. Empty dict when no visible edges exist.
        """
        return self._build_adjacency(key_index=0, value_index=1)

    def _load_index_column(
        self,
        value_column: str,
        artifact_ids: list[str] | set[str] | None = None,
    ) -> dict[str, Any]:
        """Load a single column from artifact_index as a dict keyed by artifact_id.

        Args:
            value_column: Column name to load alongside artifact_id.
            artifact_ids: Optional restriction to these IDs.

        Returns:
            Mapping of artifact ID to column value. Empty dict for no matches.
        """
        query = self._scan(TablePath.ARTIFACT_INDEX).select(
            ["artifact_id", value_column]
        )
        if artifact_ids is not None:
            query = query.filter(pl.col("artifact_id").is_in(list(artifact_ids)))
        result = query.collect()

        if result.is_empty():
            return {}

        return dict(
            zip(
                result["artifact_id"].to_list(),
                result[value_column].to_list(),
                strict=True,
            )
        )

    @about_artifacts
    @with_read_scope
    def load_type_map(self, artifact_ids: list[str] | None = None) -> dict[str, str]:
        """Bulk-load artifact type strings from the index.

        Args:
            artifact_ids: Restrict results to these IDs. If None, load
                every entry in the index.

        Returns:
            Mapping of artifact ID to type string. Empty dict for no matches.
        """
        return self._load_index_column("artifact_type", artifact_ids)

    @with_read_scope
    def load_step_map(self, artifact_ids: set[str] | None = None) -> dict[str, int]:
        """Load origin step numbers from the artifact_index.

        Args:
            artifact_ids: Restrict results to these IDs. If None, load
                every entry in the index.

        Returns:
            Mapping of artifact ID to origin step number. Empty dict for no matches.
        """
        return self._load_index_column("origin_step_number", artifact_ids)

    @with_read_scope
    def load_direct_edges_df(
        self,
        target_artifact_ids: set[str] | list[str],
        *,
        include_roles: bool = False,
        execution_ids: set[str] | list[str] | None = None,
    ) -> pl.DataFrame:
        """Read direct retained relations for explicit target content IDs.

        This uses the same visible ordinary graph as get_direct_ancestors,
        including parents without an origin step. Target IDs alone do not
        select one execution or the current attempt of a pipeline run.

        Args:
            target_artifact_ids: Target content IDs. Repeated IDs do not repeat
                rows; an empty selection returns an empty frame.
            include_roles: Include source_role and target_role.
            execution_ids: Restrict to these executions when supplied. Obtain
                current-run IDs from authoritative membership; None includes
                all visible ordinary executions, and an empty set matches none.

        Returns:
            String columns source_artifact_id and target_artifact_id, followed
            by the optional role columns. Empty results retain the same schema.
            Rows retain relation multiplicity across roles and executions; row
            order is unspecified. Diagnostic replay relations are excluded.
        """
        columns = ["source_artifact_id", "target_artifact_id"]
        if include_roles:
            columns.extend(["source_role", "target_role"])
        if not target_artifact_ids or (execution_ids is not None and not execution_ids):
            return pl.DataFrame(schema=dict.fromkeys(columns, pl.String))
        edges = self._artifact_edges(direct=True).filter(
            pl.col("target_artifact_id").is_in(target_artifact_ids)
        )
        if execution_ids is not None:
            edges = edges.filter(pl.col("execution_run_id").is_in(execution_ids))
        return edges.select(columns).collect()

    @with_read_scope
    def get_direct_ancestors(self, artifact_id: str) -> list[str]:
        """Return direct ancestor (source) artifact IDs.

        Trace one step backward in the provenance graph by querying
        artifact_edges for rows where ``artifact_id`` is the target.

        Args:
            artifact_id: Target artifact whose parents are requested.

        Returns:
            Source artifact IDs. Empty if no direct ancestors exist.
        """
        result = (
            self._artifact_edges(direct=True)
            .filter(pl.col("target_artifact_id") == artifact_id)
            .select("source_artifact_id")
            .unique()
            .collect()
        )

        if result.is_empty():
            return []

        return result["source_artifact_id"].to_list()

    @with_read_scope
    def get_direct_descendants(
        self,
        artifact_id: str,
        *,
        target_artifact_type: str | None = None,
    ) -> list[str]:
        """Return direct descendant (target) artifact IDs for one source artifact.

        Trace one step forward in the provenance graph by querying
        artifact_edges for rows where ``artifact_id`` is the source.

        Args:
            artifact_id: Source artifact whose children are requested.
            target_artifact_type: If given, only include descendants
                of this type (e.g. ``"metric"``).

        Returns:
            Descendant target artifact IDs. Empty list if no matching
            direct descendants exist.

        Raises:
            TypeError: If ``artifact_id`` is not a single ``str``.
        """
        if not isinstance(cast("object", artifact_id), str):
            msg = (
                "artifact_id must be a single str; "
                "use get_direct_descendants_map() for a collection of artifact IDs"
            )
            raise TypeError(msg)
        return self.get_direct_descendants_map(
            (artifact_id,), target_artifact_type=target_artifact_type
        ).get(artifact_id, [])

    @with_read_scope
    def get_direct_descendants_map(
        self,
        source_artifact_ids: Collection[str],
        target_artifact_type: str | None = None,
    ) -> dict[str, list[str]]:
        """Return direct descendant artifact IDs mapped by source artifact ID.

        Trace one step forward in the provenance graph by querying
        artifact_edges for rows where the given IDs are the source.

        Args:
            source_artifact_ids: Source IDs to query. An empty collection
                returns immediately.
            target_artifact_type: If given, only include descendants
                of this type (e.g. ``"metric"``).

        Returns:
            Mapping of source ID to its descendant target IDs. Sources
            with no descendants are omitted.

        Raises:
            TypeError: If ``source_artifact_ids`` is a single ``str`` or ``bytes``
                instead of a collection of artifact IDs.
        """
        if isinstance(cast("object", source_artifact_ids), (str, bytes)):
            msg = (
                "source_artifact_ids must be a collection of artifact IDs, "
                "not a single string; use get_direct_descendants(artifact_id) "
                "or pass [artifact_id]"
            )
            raise TypeError(msg)
        if not source_artifact_ids:
            return {}

        query = self._artifact_edges(direct=True).filter(
            pl.col("source_artifact_id").is_in(list(source_artifact_ids))
        )

        if target_artifact_type is not None:
            query = query.filter(pl.col("target_artifact_type") == target_artifact_type)

        result = (
            query.select(["source_artifact_id", "target_artifact_id"])
            .unique()
            .collect()
        )

        if result.is_empty():
            return {}

        descendant_map: dict[str, list[str]] = {}
        for row in result.iter_rows():
            source_id, target_id = row
            descendant_map.setdefault(source_id, []).append(target_id)
        return descendant_map

    @with_read_scope
    def get_artifact_step_number(self, artifact_id: str) -> int | None:
        """Return the origin step number for a single artifact.

        Args:
            artifact_id: Content-addressed ID to look up in the index.

        Returns:
            Origin step number, or None if the artifact is not indexed.
        """
        result = (
            self._scan(TablePath.ARTIFACT_INDEX)
            .filter(pl.col("artifact_id") == artifact_id)
            .select("origin_step_number")
            .limit(1)
            .collect()
        )

        if result.is_empty():
            return None

        step_number: int = result["origin_step_number"][0]
        return step_number

    @with_read_scope
    def get_step_range(self, artifact_ids: list[str]) -> tuple[int, int] | None:
        """Return the min and max origin step numbers for the given IDs.

        Args:
            artifact_ids: Artifact IDs to query. An empty list
                returns None immediately.

        Returns:
            ``(step_min, step_max)`` tuple, or None if no matches exist.
        """
        if not artifact_ids:
            return None

        result = (
            self._scan(TablePath.ARTIFACT_INDEX)
            .filter(pl.col("artifact_id").is_in(artifact_ids))
            .select(
                pl.col("origin_step_number").min().alias("step_min"),
                pl.col("origin_step_number").max().alias("step_max"),
            )
            .collect()
        )

        if result.is_empty() or result["step_min"][0] is None:
            return None

        return (result["step_min"][0], result["step_max"][0])

    @with_read_scope
    def load_artifact_ids_by_type(
        self,
        artifact_type: str,
        *,
        step_numbers: list[int] | None = None,
        artifact_ids: list[str] | None = None,
    ) -> set[str]:
        """Return artifact IDs from the index matching a given type.

        Args:
            artifact_type: Required type filter.
            step_numbers: If given, restrict to these origin steps.
            artifact_ids: If given, restrict to these IDs.

        Returns:
            Matching artifact IDs. Empty set if no matches exist.
        """
        query = self._scan(TablePath.ARTIFACT_INDEX).filter(
            pl.col("artifact_type") == artifact_type
        )
        if step_numbers is not None:
            query = query.filter(pl.col("origin_step_number").is_in(step_numbers))
        if artifact_ids is not None:
            query = query.filter(pl.col("artifact_id").is_in(artifact_ids))

        result = query.select("artifact_id").collect()
        return set(result["artifact_id"].to_list())

    @with_read_scope
    def load_accepted_artifact_ids_by_step(
        self,
        artifact_type: str,
        *,
        pipeline_run_id: str | None = None,
    ) -> dict[int, set[str]]:
        """Return accepted exported IDs grouped by current logical step.

        An admitted curator queries its owning run at its frozen view when
        ``pipeline_run_id`` is None. Ordinary stores select the latest run.
        Reused content keeps its original artifact identity and may occur in
        several accepted steps. This query reads exact terminal selections,
        without hydrating payloads or finding associations.

        Args:
            artifact_type: Registered artifact type to select.
            pipeline_run_id: Exact run to query. None selects the admitted
                curator's owning run, or the latest authoritative run for
                ordinary store reads.

        Returns:
            Nonempty sets of accepted IDs keyed by logical step number.
        """
        view = self._view
        if view is None:
            msg = "Accepted membership requires an active query scope"
            raise RuntimeError(msg)
        return view.accepted_artifact_ids_by_step(
            artifact_type, pipeline_run_id=pipeline_run_id
        )

    @with_read_scope
    def load_accepted_membership_df(
        self,
        *,
        pipeline_run_id: str | None = None,
        step_numbers: Sequence[int] | None = None,
        step_names: Sequence[str] | None = None,
        artifact_type: str | None = None,
        role: str | None = None,
    ) -> pl.DataFrame:
        """Return run-scoped accepted step exports with roles and origin steps.

        Reads authoritative step membership from the active view (live store
        or portable ``PublicationExport``) without hydrating artifact payloads.
        Filters AND together.

        Args:
            pipeline_run_id: Exact run to query. None selects the admitted
                curator's owning run, or the latest authoritative run for
                ordinary store reads.
            step_numbers: Optional logical step numbers to keep.
            step_names: Optional logical step names to keep.
            artifact_type: Optional artifact type filter.
            role: Optional output role filter.

        Returns:
            DataFrame with columns ``[pipeline_run_id, step_number, step_name,
            step_run_id, role, artifact_type, artifact_id, origin_step_number]``
            sorted by ``(step_number, role, artifact_id)``. Empty with exact
            schema when no rows match.
        """
        view = self._view
        if view is None:
            msg = "Accepted membership requires an active query scope"
            raise RuntimeError(msg)
        df = view.accepted_membership_df(pipeline_run_id=pipeline_run_id)
        if step_numbers is not None:
            df = df.filter(pl.col("step_number").is_in(list(step_numbers)))
        if step_names is not None:
            df = df.filter(pl.col("step_name").is_in(list(step_names)))
        if artifact_type is not None:
            df = df.filter(pl.col("artifact_type") == artifact_type)
        if role is not None:
            df = df.filter(pl.col("role") == role)
        return df

    @with_read_scope
    def load_accepted_lineage(self, *, before_step: int) -> AcceptedLineage:
        """Load exact ancestry for this run's accepted outputs and curator inputs.

        Use it instead of artifact edges when equal content from several
        executions must not be mixed.

        Args:
            before_step: Leave out this step of the run and later ones.

        Returns:
            Outputs and parents of the admitted curator's owning run. Ordinary
            stores select the latest run and have no curator inputs.
        """
        view = self._view
        if not isinstance(view, FixedStoreView):
            msg = "Accepted lineage requires an active query of a live store"
            raise RuntimeError(msg)
        return view.accepted_lineage(before_step=before_step)

    @with_read_scope
    def load_step_name_map(self, pipeline_run_id: str | None = None) -> dict[int, str]:
        """Load a mapping of step number to human-readable step name.

        Args:
            pipeline_run_id: Exact run to query. None selects the admitted
                curator's owning run, or the most recent authoritative run
                for ordinary store reads.

        Returns:
            Mapping of logical step number to its latest attempt's step name.
            Empty when the selected run has no steps.
        """
        view = self._view
        if view is None:
            msg = "Step-name reads require an active query scope"
            raise RuntimeError(msg)
        return view.step_names(pipeline_run_id)

    @with_read_scope
    def load_edges_df(
        self,
        step_min: int,
        step_max: int,
        *,
        include_target_type: bool = False,
        include_roles: bool = False,
        execution_ids: set[str] | list[str] | None = None,
    ) -> pl.DataFrame:
        """Load edges whose endpoints' origin steps fall within a range.

        Origin steps belong to the artifacts' first committed rows; cached
        reuse does not change them to current-run logical step numbers.

        Args:
            step_min: Minimum origin step number (inclusive).
            step_max: Maximum origin step number (inclusive).
            include_target_type: When True, include ``target_artifact_type``
                column in the output.
            include_roles: When True, include ``source_role``
                and ``target_role`` columns.
            execution_ids: When provided, restrict edges to executions in an
                authoritative current-run membership projection.

        Returns:
            DataFrame with columns ``[source_artifact_id,
            target_artifact_id]`` (plus ``target_artifact_type`` when
            ``include_target_type`` is True; plus ``source_role``,
            ``target_role`` when ``include_roles`` is True).
            An edge that several executions recorded appears once. Empty with
            correct schema when no edges match.
        """
        base_cols = ["source_artifact_id", "target_artifact_id"]
        extra_cols: list[str] = []
        if include_target_type:
            extra_cols.append("target_artifact_type")
        if include_roles:
            extra_cols.extend(["source_role", "target_role"])
        output_cols = [*base_cols, *extra_cols]
        empty = pl.DataFrame(schema=dict.fromkeys(output_cols, pl.String))

        edges = self._artifact_edges(direct=False)
        if execution_ids is not None:
            edges = edges.filter(pl.col("execution_run_id").is_in(execution_ids))
        edges = edges.select(output_cols).unique()
        index = self._scan(TablePath.ARTIFACT_INDEX).select(
            ["artifact_id", "origin_step_number"]
        )

        result = (
            edges.join(index, left_on="source_artifact_id", right_on="artifact_id")
            .rename({"origin_step_number": "source_step"})
            .join(index, left_on="target_artifact_id", right_on="artifact_id")
            .rename({"origin_step_number": "target_step"})
            .filter(
                (pl.col("source_step") >= step_min)
                & (pl.col("source_step") <= step_max)
                & (pl.col("target_step") >= step_min)
                & (pl.col("target_step") <= step_max)
            )
            .select(output_cols)
            .collect()
        )

        return result if not result.is_empty() else empty

    def _walk_transitive(
        self,
        artifact_id: str,
        *,
        frontier_col: str,
        collect_col: str,
        type_col: str | None = None,
        type_value: str | None = None,
    ) -> list[str]:
        """Iterative BFS over provenance edges in one direction.

        Walk from ``artifact_id`` by repeatedly matching the current
        frontier against ``frontier_col`` and collecting the opposite
        endpoint (``collect_col``). Shared by the ancestor (backward) and
        descendant (forward) walks with the source/target roles swapped.

        Args:
            artifact_id: Starting artifact ID.
            frontier_col: Edge column matched against the current frontier
                (``target_artifact_id`` backward, ``source_artifact_id``
                forward).
            collect_col: Edge column whose values form the next frontier
                (the opposite endpoint of ``frontier_col``).
            type_col: Edge column carrying the collected node's type. When
                given, only nodes whose ``type_col`` equals ``type_value``
                are returned; the walk itself still traverses every edge.
            type_value: Required type when ``type_col`` is set.

        Returns:
            Reachable artifact IDs (excludes the starting artifact). When
            ``type_col`` is set, only type-matching IDs. Empty list if no
            matches exist.
        """
        select_cols = [frontier_col, collect_col]
        if type_col is not None:
            select_cols.append(type_col)

        edges = self._artifact_edges(direct=False).select(select_cols).collect()
        if edges.is_empty():
            return []

        collected: set[str] = set()
        type_matched: set[str] = set()
        frontier = {artifact_id}

        while frontier:
            next_edges = edges.filter(pl.col(frontier_col).is_in(sorted(frontier)))
            next_ids = set(next_edges[collect_col].to_list())
            new = next_ids - collected - {artifact_id}

            if type_col is not None and new:
                matched = next_edges.filter(
                    (pl.col(type_col) == type_value)
                    & pl.col(collect_col).is_in(sorted(new))
                )
                type_matched.update(matched[collect_col].to_list())

            collected.update(new)
            frontier = new

        if type_col is not None:
            return list(type_matched)
        return list(collected)

    @with_read_scope
    def get_ancestor_ids(
        self,
        artifact_id: str,
        *,
        ancestor_type: str | None = None,
    ) -> list[str]:
        """Return all transitive ancestor IDs reachable via backward walk.

        Iterative BFS backward through provenance edges from
        ``artifact_id``, collecting all reachable ancestors.

        Args:
            artifact_id: Starting artifact ID.
            ancestor_type: If given, only return ancestors of this type.

        Returns:
            Ancestor artifact IDs (excludes the starting artifact itself).
            Empty list if no ancestors exist.
        """
        ancestor_ids = self._walk_transitive(
            artifact_id,
            frontier_col="target_artifact_id",
            collect_col="source_artifact_id",
        )
        if not ancestor_ids:
            return []

        if ancestor_type is not None:
            type_map = self.load_type_map(ancestor_ids)
            ancestor_ids = [
                aid for aid in ancestor_ids if type_map.get(aid) == ancestor_type
            ]

        return ancestor_ids

    def _trace_graph_df(
        self,
        artifact_ids: Collection[str] | pl.Series,
        *,
        frontier_col: str,
        collect_col: str,
        edge_type_col: str,
        output_id_col: str,
        output_type_col: str,
        include_self: bool,
        target_type: str | None,
        max_depth: int | None,
        stop_at_types: Sequence[str] | None,
        execution_ids: Sequence[str] | set[str] | None,
    ) -> pl.DataFrame:
        """Single-scan iterative Polars BFS returning all reachable pairs with min hops."""
        if isinstance(artifact_ids, str):
            msg = "artifact_ids must be a collection of artifact IDs, not a bare string"
            raise TypeError(msg)
        if isinstance(stop_at_types, str):
            msg = "stop_at_types must be a sequence of type names, not a bare string"
            raise TypeError(msg)
        if max_depth is not None and max_depth < 0:
            msg = f"max_depth must be non-negative, got {max_depth}"
            raise ValueError(msg)

        output_schema: dict[str, pl.DataType | type[pl.DataType]] = {
            "artifact_id": pl.String,
            output_id_col: pl.String,
            output_type_col: pl.String,
            "min_hops": pl.Int32,
        }
        empty = pl.DataFrame(schema=output_schema)

        seed_series = (
            artifact_ids.cast(pl.String).drop_nulls().unique()
            if isinstance(artifact_ids, pl.Series)
            else pl.Series(
                "root_id", list(dict.fromkeys(artifact_ids)), dtype=pl.String
            )
        )
        if seed_series.is_empty():
            return empty
        seeds_df = pl.DataFrame({"root_id": seed_series})

        if max_depth == 0 and not include_self:
            return empty
        if execution_ids is not None and not execution_ids and not include_self:
            return empty

        index_df = (
            self._scan(TablePath.ARTIFACT_INDEX)
            .select("artifact_id", "artifact_type")
            .collect()
        )
        reached_frames: list[pl.DataFrame] = []

        if include_self:
            self_rows = seeds_df.join(
                index_df, left_on="root_id", right_on="artifact_id", how="inner"
            ).select(
                pl.col("root_id"),
                pl.col("root_id").alias("node_id"),
                pl.col("artifact_type").alias("node_type"),
                pl.lit(0, dtype=pl.Int32).alias("min_hops"),
            )
            if not self_rows.is_empty():
                reached_frames.append(self_rows)

        should_walk = (max_depth is None or max_depth > 0) and (
            execution_ids is None or bool(execution_ids)
        )
        if should_walk:
            edges_query = self._artifact_edges(direct=False)
            if execution_ids is not None:
                edges_query = edges_query.filter(
                    pl.col("execution_run_id").is_in(list(execution_ids))
                )
            edges_df = (
                edges_query.select(frontier_col, collect_col, edge_type_col)
                .unique()
                .collect()
            )
            if not edges_df.is_empty():
                edges_typed = (
                    edges_df.join(
                        index_df.rename({"artifact_type": "_index_type"}),
                        left_on=collect_col,
                        right_on="artifact_id",
                        how="left",
                    )
                    .select(
                        pl.col(frontier_col),
                        pl.col(collect_col),
                        pl.coalesce(
                            [pl.col("_index_type"), pl.col(edge_type_col)]
                        ).alias("node_type"),
                    )
                    .unique()
                )
                stop_types = (
                    [str(t) for t in set(stop_at_types)] if stop_at_types else []
                )
                visited = seeds_df.select(
                    pl.col("root_id"), pl.col("root_id").alias("node_id")
                )
                frontier = visited
                depth = 0
                while not frontier.is_empty():
                    if max_depth is not None and depth >= max_depth:
                        break
                    depth += 1
                    stepped = (
                        frontier.join(
                            edges_typed,
                            left_on="node_id",
                            right_on=frontier_col,
                            how="inner",
                        )
                        .select(
                            pl.col("root_id"),
                            pl.col(collect_col).alias("node_id"),
                            pl.col("node_type"),
                        )
                        .unique()
                    )
                    if stepped.is_empty():
                        break
                    stepped = stepped.join(
                        visited, on=["root_id", "node_id"], how="anti"
                    )
                    if stepped.is_empty():
                        break
                    reached_frames.append(
                        stepped.with_columns(
                            pl.lit(depth, dtype=pl.Int32).alias("min_hops")
                        )
                    )
                    visited = pl.concat([visited, stepped.select("root_id", "node_id")])
                    if stop_types:
                        frontier = stepped.filter(
                            ~pl.col("node_type").is_in(stop_types)
                        ).select("root_id", "node_id")
                    else:
                        frontier = stepped.select("root_id", "node_id")

        if not reached_frames:
            return empty

        result = pl.concat(reached_frames)
        if target_type is not None:
            result = result.filter(pl.col("node_type") == target_type)
        if result.is_empty():
            return empty

        return result.rename(
            {
                "root_id": "artifact_id",
                "node_id": output_id_col,
                "node_type": output_type_col,
            }
        ).sort("artifact_id", "min_hops", output_id_col)

    @with_read_scope
    def trace_ancestors_df(
        self,
        artifact_ids: Collection[str] | pl.Series,
        *,
        include_self: bool = False,
        ancestor_type: str | None = None,
        max_depth: int | None = None,
        stop_at_types: Sequence[str] | None = None,
        execution_ids: Sequence[str] | set[str] | None = None,
    ) -> pl.DataFrame:
        """Batch-trace transitive ancestors for many artifacts in one edge scan.

        Uses iterative Polars frontier joins with visited-pair anti-joins and
        preserves all reachable ancestors without dropping multi-parent ties.
        When ``stop_at_types`` is set, nodes of those types are still recorded
        when reached, but traversal does not expand past them.

        Args:
            artifact_ids: Starting artifact IDs.
            include_self: When True, include indexed starting artifacts at
                ``min_hops == 0``.
            ancestor_type: Optional artifact type filter on returned ancestors.
            max_depth: Optional maximum hop count (non-negative).
            stop_at_types: Optional artifact types acting as traversal barriers
                (reached nodes of these types are not expanded further; seed
                nodes at depth 0 are always expanded).
            execution_ids: Optional restriction to edges produced by these
                execution IDs.

        Returns:
            DataFrame with columns ``[artifact_id, ancestor_id, ancestor_type,
            min_hops]`` sorted by ``(artifact_id, min_hops, ancestor_id)``.
        """
        return self._trace_graph_df(
            artifact_ids,
            frontier_col="target_artifact_id",
            collect_col="source_artifact_id",
            edge_type_col="source_artifact_type",
            output_id_col="ancestor_id",
            output_type_col="ancestor_type",
            include_self=include_self,
            target_type=ancestor_type,
            max_depth=max_depth,
            stop_at_types=stop_at_types,
            execution_ids=execution_ids,
        )

    @with_read_scope
    def trace_descendants_df(
        self,
        artifact_ids: Collection[str] | pl.Series,
        *,
        include_self: bool = False,
        descendant_type: str | None = None,
        max_depth: int | None = None,
        stop_at_types: Sequence[str] | None = None,
        execution_ids: Sequence[str] | set[str] | None = None,
    ) -> pl.DataFrame:
        """Batch-trace transitive descendants for many artifacts in one edge scan.

        Uses iterative Polars frontier joins with visited-pair anti-joins and
        preserves all reachable descendants without dropping ties. When
        ``stop_at_types`` is set, nodes of those types are still recorded when
        reached, but traversal does not expand past them (for example, stopping
        at child entities while collecting 2-hop metrics through intermediate
        arrays).

        Args:
            artifact_ids: Starting artifact IDs.
            include_self: When True, include indexed starting artifacts at
                ``min_hops == 0``.
            descendant_type: Optional artifact type filter on returned
                descendants.
            max_depth: Optional maximum hop count (non-negative).
            stop_at_types: Optional artifact types acting as traversal barriers
                (reached nodes of these types are not expanded further; seed
                nodes at depth 0 are always expanded).
            execution_ids: Optional restriction to edges produced by these
                execution IDs.

        Returns:
            DataFrame with columns ``[artifact_id, descendant_id,
            descendant_type, min_hops]`` sorted by ``(artifact_id, min_hops,
            descendant_id)``.
        """
        return self._trace_graph_df(
            artifact_ids,
            frontier_col="source_artifact_id",
            collect_col="target_artifact_id",
            edge_type_col="target_artifact_type",
            output_id_col="descendant_id",
            output_type_col="descendant_type",
            include_self=include_self,
            target_type=descendant_type,
            max_depth=max_depth,
            stop_at_types=stop_at_types,
            execution_ids=execution_ids,
        )

    @with_read_scope
    def get_descendant_ids(
        self,
        artifact_id: str,
        *,
        descendant_type: str | None = None,
    ) -> list[str]:
        """Return all transitive descendant IDs reachable via forward walk.

        Iterative BFS forward through provenance edges from
        ``artifact_id``, collecting all reachable descendants.

        Args:
            artifact_id: Starting artifact ID.
            descendant_type: If given, only return descendants of this type.

        Returns:
            Descendant artifact IDs (excludes the starting artifact itself).
            Empty list if no descendants exist.
        """
        return self._walk_transitive(
            artifact_id,
            frontier_col="source_artifact_id",
            collect_col="target_artifact_id",
            type_col="target_artifact_type" if descendant_type is not None else None,
            type_value=descendant_type,
        )
