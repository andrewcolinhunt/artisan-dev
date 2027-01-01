"""Declarative, cardinality-checked lineage projection into Polars DataFrames.

Projects an anchor cohort alongside selected ancestor and descendant hops inside
one consistent read scope, enforcing explicit cardinality guarantees and
preserving exact unrounded metrics across live stores and portable
``PublicationExport`` bundles.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from contextlib import nullcontext
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Annotated, Any, Literal, Self, cast

import polars as pl
from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.errors import LineageAmbiguityError
from artisan.schemas.enums import TablePath
from artisan.utils.dicts import flatten_dict

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore


_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1
_ANCHOR_BASE_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "artifact_id": pl.String,
    "artifact_type": pl.String,
    "role": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "origin_step_number": pl.Int32,
}


class AnchorSpec(BaseModel):
    """Select the anchor rows for ``project_lineage``.

    When ``pipeline_run_id``, ``step_name``, ``step_number``, or ``role`` is
    provided, anchors are selected from run-scoped accepted step membership
    (defaulting ``pipeline_run_id=None`` to the run of a fixed view or latest
    authoritative run). Otherwise anchors are selected directly from the
    store's artifact index.
    """

    model_config = ConfigDict(extra="forbid")

    pipeline_run_id: str | None = None
    step_name: str | None = None
    step_number: Annotated[int, Field(ge=0)] | None = None
    role: str | None = None
    artifact_type: str | None = None
    artifact_ids: list[str] | None = None
    metadata_keys: list[str] = Field(default_factory=list)
    include_name: bool = True

    @property
    def is_run_scoped(self) -> bool:
        """Return whether anchor selection requires run-scoped membership."""
        return any(
            value is not None
            for value in (
                self.pipeline_run_id,
                self.step_name,
                self.step_number,
                self.role,
            )
        )


class LineageHopSpec(BaseModel):
    """Describe one ancestor or descendant lineage projection column group."""

    model_config = ConfigDict(extra="forbid")

    step_name: str | None = None
    step_number: Annotated[int, Field(ge=0)] | None = None
    role: str | None = None
    artifact_type: str | None = None
    edge_source_role: str | None = None
    edge_target_role: str | None = None
    max_depth: Annotated[int, Field(ge=1)] | None = None
    stop_at_types: tuple[str, ...] = ()
    multi: Literal["error", "rows", "list"] = "error"
    include_name: bool = False
    include_step: bool = False
    metadata_keys: list[str] = Field(default_factory=list)
    flatten_metrics: bool = True
    metric_names: list[str] | None = None

    @model_validator(mode="after")
    def _validate_hop(self) -> Self:
        if (
            self.multi == "list"
            and self.artifact_type == "metric"
            and self.flatten_metrics
        ):
            msg = (
                "flatten_metrics=True is not supported with multi='list' on "
                "metric projections; set flatten_metrics=False, use "
                "multi='rows', or narrow the step/role selector"
            )
            raise ValueError(msg)
        if self.multi == "list" and self.metric_names is not None:
            msg = (
                "metric_names is not supported with multi='list'; use "
                "multi='rows' or narrow the step/role selector"
            )
            raise ValueError(msg)
        return self


class AncestorSpec(LineageHopSpec):
    """Project matching upstream ancestors onto each anchor row."""


class DescendantSpec(LineageHopSpec):
    """Project matching downstream descendants onto each anchor or ancestor."""

    from_ancestor: str | None = None
    through_ancestors: bool = False

    @model_validator(mode="after")
    def _validate_descendant(self) -> Self:
        if self.from_ancestor is not None and self.through_ancestors:
            msg = "Cannot combine from_ancestor and through_ancestors on one DescendantSpec"
            raise ValueError(msg)
        return self


@dataclass
class _ResolvedHop:
    alias: str
    spec: LineageHopSpec
    join_col: str
    pairs: pl.DataFrame  # columns: [join_key, matched_id, min_hops]
    step_lookup: pl.DataFrame | None = None
    flatten_metrics: bool = False


@dataclass
class _ProjectionContext:
    store: ArtifactStore
    anchor: AnchorSpec
    _run_membership: pl.DataFrame | None = None
    _index_df: pl.DataFrame | None = None
    _type_by_id: dict[str, str] | None = None
    _metadata_by_id: dict[str, dict[str, Any]] | None = None
    _ancestor_traces: dict[tuple[tuple[str, ...], int | None], pl.DataFrame] = field(
        default_factory=dict
    )
    _descendant_traces: dict[tuple[Any, tuple[str, ...], int | None], pl.DataFrame] = (
        field(default_factory=dict)
    )

    def run_membership(self) -> pl.DataFrame:
        if self._run_membership is None:
            self._run_membership = self.store.provenance.load_accepted_membership_df(
                pipeline_run_id=self.anchor.pipeline_run_id
            )
        return self._run_membership

    def index_df(self) -> pl.DataFrame:
        if self._index_df is None:
            self._index_df = (
                self.store._scan(TablePath.ARTIFACT_INDEX)
                .select(
                    "artifact_id", "artifact_type", "origin_step_number", "metadata"
                )
                .collect()
            )
        return self._index_df

    def type_map(self) -> dict[str, str]:
        if self._type_by_id is None:
            index = self.index_df()
            self._type_by_id = dict(
                zip(
                    index["artifact_id"].to_list(),
                    index["artifact_type"].to_list(),
                    strict=True,
                )
            )
        return self._type_by_id

    def metadata_map(self) -> dict[str, dict[str, Any]]:
        if self._metadata_by_id is None:
            parsed: dict[str, dict[str, Any]] = {}
            for row in self.index_df().select("artifact_id", "metadata").iter_rows():
                raw = row[1]
                if not raw:
                    parsed[row[0]] = {}
                    continue
                try:
                    value = json.loads(raw)
                except (ValueError, TypeError):
                    value = {}
                parsed[row[0]] = value if isinstance(value, dict) else {}
            self._metadata_by_id = parsed
        return self._metadata_by_id

    def trace_ancestors(
        self,
        anchor_ids: list[str],
        *,
        stop_at_types: tuple[str, ...],
        max_depth: int | None,
    ) -> pl.DataFrame:
        key = (stop_at_types, max_depth)
        if key in self._ancestor_traces:
            return self._ancestor_traces[key]
        if not stop_at_types and ((), None) in self._ancestor_traces:
            full = self._ancestor_traces[((), None)]
            filtered = (
                full.filter(pl.col("min_hops") <= max_depth)
                if max_depth is not None
                else full
            )
            self._ancestor_traces[key] = filtered
            return filtered
        traced = self.store.provenance.trace_ancestors_df(
            anchor_ids,
            stop_at_types=stop_at_types or None,
            max_depth=max_depth,
        )
        self._ancestor_traces[key] = traced
        return traced

    def trace_descendants(
        self,
        start_key: Any,
        start_ids: list[str],
        *,
        stop_at_types: tuple[str, ...],
        max_depth: int | None,
    ) -> pl.DataFrame:
        key = (start_key, stop_at_types, max_depth)
        if key in self._descendant_traces:
            return self._descendant_traces[key]
        if not stop_at_types and (start_key, (), None) in self._descendant_traces:
            full = self._descendant_traces[(start_key, (), None)]
            filtered = (
                full.filter(pl.col("min_hops") <= max_depth)
                if max_depth is not None
                else full
            )
            self._descendant_traces[key] = filtered
            return filtered
        traced = self.store.provenance.trace_descendants_df(
            start_ids,
            stop_at_types=stop_at_types or None,
            max_depth=max_depth,
        )
        self._descendant_traces[key] = traced
        return traced


def project_lineage(
    store: ArtifactStore,
    *,
    anchor: AnchorSpec,
    ancestors: Mapping[str, AncestorSpec] | None = None,
    descendants: Mapping[str, DescendantSpec] | None = None,
    separator: str = "::",
) -> pl.DataFrame:
    """Project an anchor cohort with cardinality-checked ancestor/descendant hops.

    Activates one read scope on ``store`` so membership, provenance edges,
    index metadata, and hydrated metrics reflect a single consistent view on
    both live stores and ``PublicationExport.open_store()`` bundles.

    Args:
        store: Open ``ArtifactStore`` (live store, one a curator receives, or
            portable ``PublicationExport.open_store()``).
        anchor: Selection specification for the base anchor rows.
        ancestors: Optional mapping of projection alias to ``AncestorSpec``.
        descendants: Optional mapping of projection alias to ``DescendantSpec``.
        separator: Column-name separator between projection alias and field or
            metric name. Defaults to ``"::"``.

    Returns:
        Polars DataFrame containing one row per anchor (or expanded rows under
        ``multi="rows"``), preserving unmatched anchors via left joins and
        exact unrounded metric dtypes.

    Raises:
        ValueError: Projection configuration, aliases, or ``separator`` are
            invalid.
        LineageAmbiguityError: Any projection with ``multi="error"`` matches
            more than one artifact for an anchor or source row.
    """
    anchor = AnchorSpec.model_validate(anchor)
    ancestors_map = {
        alias: AncestorSpec.model_validate(spec)
        for alias, spec in (ancestors or {}).items()
    }
    descendants_map = {
        alias: DescendantSpec.model_validate(spec)
        for alias, spec in (descendants or {}).items()
    }
    _validate_projection_inputs(ancestors_map, descendants_map, separator)

    scope = store._read_scope
    ctx_mgr = scope.activate() if scope is not None else nullcontext()
    with ctx_mgr:
        ctx = _ProjectionContext(store=store, anchor=anchor)
        df = _build_anchor_frame(ctx)
        if df.is_empty():
            return _empty_projection_frame(
                anchor, ancestors_map, descendants_map, separator
            )

        anchor_ids = df["artifact_id"].unique(maintain_order=True).to_list()
        need_unfiltered_anc = any(
            not spec.stop_at_types and spec.max_depth is None
            for spec in ancestors_map.values()
        ) or any(spec.through_ancestors for spec in descendants_map.values())
        if need_unfiltered_anc:
            ctx.trace_ancestors(anchor_ids, stop_at_types=(), max_depth=None)

        resolved_ancestors: dict[str, _ResolvedHop] = {}
        for alias, anc_spec in ancestors_map.items():
            resolved = _resolve_ancestor_hop(ctx, alias, anc_spec, anchor_ids)
            resolved_ancestors[alias] = resolved

        resolved_descendants: dict[str, _ResolvedHop] = {}
        for alias, desc_spec in descendants_map.items():
            resolved = _resolve_descendant_hop(
                ctx,
                alias,
                desc_spec,
                anchor_ids=anchor_ids,
                resolved_ancestors=resolved_ancestors,
                separator=separator,
            )
            resolved_descendants[alias] = resolved

        all_hops = [*resolved_ancestors.values(), *resolved_descendants.values()]
        for hop in all_hops:
            hop.flatten_metrics = _should_flatten_metrics(ctx, hop)
        names_map = _bulk_load_names(store, anchor, anchor_ids, all_hops)
        metric_payloads = _bulk_load_metrics(store, all_hops)

        df = _attach_anchor_extras(df, ctx, anchor, names_map, separator)
        for hop in all_hops:
            df = _join_hop(
                df,
                hop=hop,
                ctx=ctx,
                names_map=names_map,
                metric_payloads=metric_payloads,
                separator=separator,
            )
        return df


def _validate_projection_inputs(
    ancestors: Mapping[str, AncestorSpec],
    descendants: Mapping[str, DescendantSpec],
    separator: str,
) -> None:
    if not separator:
        msg = "separator must be a non-empty string"
        raise ValueError(msg)
    for alias in (*ancestors, *descendants):
        if not alias:
            msg = "Projection aliases must be non-empty strings"
            raise ValueError(msg)
    overlap = set(ancestors) & set(descendants)
    if overlap:
        msg = f"Duplicate projection aliases across ancestors and descendants: {sorted(overlap)}"
        raise ValueError(msg)
    for alias, spec in descendants.items():
        if spec.from_ancestor is not None and spec.from_ancestor not in ancestors:
            msg = (
                f"Descendant projection {alias!r} references unknown ancestor "
                f"{spec.from_ancestor!r}"
            )
            raise ValueError(msg)


def _unique_ordered(values: list[str]) -> list[str]:
    return list(dict.fromkeys(values))


def _build_anchor_frame(ctx: _ProjectionContext) -> pl.DataFrame:
    anchor = ctx.anchor
    if anchor.is_run_scoped:
        df = ctx.run_membership()
        if anchor.step_number is not None:
            df = df.filter(pl.col("step_number") == anchor.step_number)
        if anchor.step_name is not None:
            df = df.filter(pl.col("step_name") == anchor.step_name)
        if anchor.role is not None:
            df = df.filter(pl.col("role") == anchor.role)
        if anchor.artifact_type is not None:
            df = df.filter(pl.col("artifact_type") == anchor.artifact_type)
        if anchor.artifact_ids is not None:
            df = df.filter(pl.col("artifact_id").is_in(anchor.artifact_ids))
        return df.select(list(_ANCHOR_BASE_SCHEMA))

    df = ctx.index_df()
    if anchor.artifact_type is not None:
        df = df.filter(pl.col("artifact_type") == anchor.artifact_type)
    if anchor.artifact_ids is not None:
        df = df.filter(pl.col("artifact_id").is_in(anchor.artifact_ids))
    if df.is_empty():
        return pl.DataFrame(schema=_ANCHOR_BASE_SCHEMA)
    return (
        df.select("artifact_id", "artifact_type", "origin_step_number")
        .with_columns(
            pl.lit(None, dtype=pl.String).alias("role"),
            pl.lit(None, dtype=pl.Int32).alias("step_number"),
            pl.lit(None, dtype=pl.String).alias("step_name"),
        )
        .select(list(_ANCHOR_BASE_SCHEMA))
        .sort("artifact_id")
    )


def _empty_projection_frame(
    anchor: AnchorSpec,
    ancestors: Mapping[str, AncestorSpec],
    descendants: Mapping[str, DescendantSpec],
    separator: str,
) -> pl.DataFrame:
    schema: dict[str, pl.DataType | type[pl.DataType]] = dict(_ANCHOR_BASE_SCHEMA)
    if anchor.include_name:
        schema["original_name"] = pl.String
    for key in _unique_ordered(anchor.metadata_keys):
        schema[f"meta{separator}{key}"] = pl.String

    for alias, spec in (*ancestors.items(), *descendants.items()):
        is_list = spec.multi == "list"
        str_dtype: pl.DataType | type[pl.DataType] = (
            pl.List(pl.String) if is_list else pl.String
        )
        int_dtype: pl.DataType | type[pl.DataType] = (
            pl.List(pl.Int32) if is_list else pl.Int32
        )
        schema[f"{alias}{separator}artifact_id"] = str_dtype
        if spec.include_name:
            schema[f"{alias}{separator}original_name"] = str_dtype
        if spec.include_step:
            schema[f"{alias}{separator}step_number"] = int_dtype
            schema[f"{alias}{separator}step_name"] = str_dtype
        for key in _unique_ordered(spec.metadata_keys):
            schema[f"{alias}{separator}meta{separator}{key}"] = str_dtype
        if (
            spec.artifact_type in (None, "metric")
            and spec.flatten_metrics
            and spec.multi != "list"
            and spec.metric_names is not None
        ):
            for metric_name in _unique_ordered(spec.metric_names):
                schema[f"{alias}{separator}{metric_name}"] = pl.Float64
    return pl.DataFrame(schema=schema)


def _filter_membership_for_hop(
    ctx: _ProjectionContext, spec: LineageHopSpec
) -> pl.DataFrame | None:
    needs_membership = any(
        value is not None for value in (spec.step_name, spec.step_number, spec.role)
    )
    if not needs_membership and not spec.include_step:
        return None
    membership = ctx.run_membership()
    if spec.step_number is not None:
        membership = membership.filter(pl.col("step_number") == spec.step_number)
    if spec.step_name is not None:
        membership = membership.filter(pl.col("step_name") == spec.step_name)
    if spec.role is not None:
        membership = membership.filter(pl.col("role") == spec.role)
    if spec.artifact_type is not None:
        membership = membership.filter(pl.col("artifact_type") == spec.artifact_type)
    return membership


def _filter_pairs_by_edge_roles(
    store: ArtifactStore,
    pairs: pl.DataFrame,
    *,
    direction: Literal["ancestor", "descendant"],
    reached_from_start: pl.DataFrame,
    max_depth: int | None,
    edge_source_role: str | None,
    edge_target_role: str | None,
) -> pl.DataFrame:
    if pairs.is_empty():
        return pairs
    if direction == "ancestor":
        # Direct edge (matched_id -> child) where child is reached backward from
        # join_key (including join_key at hop 0) within depth < max_depth.
        valid_children = (
            reached_from_start.filter(pl.col("min_hops") < max_depth)
            if max_depth is not None
            else reached_from_start
        )
        target_ids = valid_children["node_id"].unique().to_list()
        direct_edges = store.provenance.load_direct_edges_df(
            target_ids, include_roles=True
        )
        direct_edges = _filter_edge_role_columns(
            direct_edges, edge_source_role, edge_target_role
        )
        if direct_edges.is_empty():
            return pairs.clear()
        matched = (
            valid_children.join(
                direct_edges,
                left_on="node_id",
                right_on="target_artifact_id",
                how="inner",
            )
            .filter(pl.col("source_artifact_id") != pl.col("node_id"))
            .select("join_key", pl.col("source_artifact_id").alias("matched_id"))
            .unique()
        )
        return pairs.join(matched, on=["join_key", "matched_id"], how="semi")

    # Descendant direction: direct edge (parent -> matched_id) where parent is
    # reached forward from join_key (including join_key at hop 0) within depth < max_depth.
    valid_parents = (
        reached_from_start.filter(pl.col("min_hops") < max_depth)
        if max_depth is not None
        else reached_from_start
    )
    target_ids = pairs["matched_id"].unique().to_list()
    direct_edges = store.provenance.load_direct_edges_df(target_ids, include_roles=True)
    direct_edges = _filter_edge_role_columns(
        direct_edges, edge_source_role, edge_target_role
    )
    if direct_edges.is_empty():
        return pairs.clear()
    matched = (
        valid_parents.join(
            direct_edges,
            left_on="node_id",
            right_on="source_artifact_id",
            how="inner",
        )
        .filter(pl.col("target_artifact_id") != pl.col("node_id"))
        .select("join_key", pl.col("target_artifact_id").alias("matched_id"))
        .unique()
    )
    return pairs.join(matched, on=["join_key", "matched_id"], how="semi")


def _filter_edge_role_columns(
    edges: pl.DataFrame,
    edge_source_role: str | None,
    edge_target_role: str | None,
) -> pl.DataFrame:
    if edge_source_role is not None:
        edges = edges.filter(pl.col("source_role") == edge_source_role)
    if edge_target_role is not None:
        edges = edges.filter(pl.col("target_role") == edge_target_role)
    return edges


def _resolve_ancestor_hop(
    ctx: _ProjectionContext,
    alias: str,
    spec: AncestorSpec,
    anchor_ids: list[str],
) -> _ResolvedHop:
    trace = ctx.trace_ancestors(
        anchor_ids,
        stop_at_types=spec.stop_at_types,
        max_depth=spec.max_depth,
    )
    filtered = trace
    if spec.artifact_type is not None:
        filtered = filtered.filter(pl.col("ancestor_type") == spec.artifact_type)
    pairs = filtered.select(
        pl.col("artifact_id").alias("join_key"),
        pl.col("ancestor_id").alias("matched_id"),
        pl.col("min_hops"),
    )

    membership = _filter_membership_for_hop(ctx, spec)
    if any(
        value is not None for value in (spec.step_name, spec.step_number, spec.role)
    ):
        assert membership is not None
        pairs = pairs.join(
            membership.select(pl.col("artifact_id").alias("matched_id")).unique(),
            on="matched_id",
            how="semi",
        )

    if spec.edge_source_role is not None or spec.edge_target_role is not None:
        self_nodes = pl.DataFrame(
            {
                "join_key": anchor_ids,
                "node_id": anchor_ids,
                "min_hops": [0] * len(anchor_ids),
            },
            schema={"join_key": pl.String, "node_id": pl.String, "min_hops": pl.Int32},
        )
        reached = pl.concat(
            [
                self_nodes,
                trace.select(
                    pl.col("artifact_id").alias("join_key"),
                    pl.col("ancestor_id").alias("node_id"),
                    pl.col("min_hops"),
                ),
            ]
        )
        pairs = _filter_pairs_by_edge_roles(
            ctx.store,
            pairs,
            direction="ancestor",
            reached_from_start=reached,
            max_depth=spec.max_depth,
            edge_source_role=spec.edge_source_role,
            edge_target_role=spec.edge_target_role,
        )

    if spec.multi == "error":
        _assert_scalar_cardinality(ctx, alias, pairs)

    step_lookup = _build_step_lookup(membership) if spec.include_step else None
    return _ResolvedHop(
        alias=alias,
        spec=spec,
        join_col="artifact_id",
        pairs=pairs,
        step_lookup=step_lookup,
    )


def _resolve_descendant_hop(
    ctx: _ProjectionContext,
    alias: str,
    spec: DescendantSpec,
    *,
    anchor_ids: list[str],
    resolved_ancestors: Mapping[str, _ResolvedHop],
    separator: str,
) -> _ResolvedHop:
    empty_pairs = pl.DataFrame(
        schema={"join_key": pl.String, "matched_id": pl.String, "min_hops": pl.Int32}
    )
    compose_map: pl.DataFrame | None = None
    if spec.from_ancestor is not None:
        anc_hop = resolved_ancestors[spec.from_ancestor]
        start_ids = anc_hop.pairs["matched_id"].unique(maintain_order=True).to_list()
        start_key: Any = ("ancestor", spec.from_ancestor)
        if anc_hop.spec.multi == "list":
            join_col = "artifact_id"
            compose_map = anc_hop.pairs.select(
                pl.col("join_key").alias("anchor_id"),
                pl.col("matched_id").alias("start_id"),
            ).unique()
        else:
            join_col = f"{spec.from_ancestor}{separator}artifact_id"
    elif spec.through_ancestors:
        anc_trace = ctx.trace_ancestors(anchor_ids, stop_at_types=(), max_depth=None)
        self_map = pl.DataFrame(
            {"anchor_id": anchor_ids, "start_id": anchor_ids},
            schema={"anchor_id": pl.String, "start_id": pl.String},
        )
        compose_map = pl.concat(
            [
                self_map,
                anc_trace.select(
                    pl.col("artifact_id").alias("anchor_id"),
                    pl.col("ancestor_id").alias("start_id"),
                ),
            ]
        ).unique()
        start_ids = compose_map["start_id"].unique(maintain_order=True).to_list()
        start_key = "__through_ancestors__"
        join_col = "artifact_id"
    else:
        start_ids = anchor_ids
        start_key = "__anchor__"
        join_col = "artifact_id"

    membership = _filter_membership_for_hop(ctx, spec)
    step_lookup = _build_step_lookup(membership) if spec.include_step else None
    if not start_ids:
        return _ResolvedHop(
            alias=alias,
            spec=spec,
            join_col=join_col,
            pairs=empty_pairs,
            step_lookup=step_lookup,
        )

    trace = ctx.trace_descendants(
        start_key,
        start_ids,
        stop_at_types=spec.stop_at_types,
        max_depth=spec.max_depth,
    )
    filtered = trace
    if spec.artifact_type is not None:
        filtered = filtered.filter(pl.col("descendant_type") == spec.artifact_type)
    pairs = filtered.select(
        pl.col("artifact_id").alias("join_key"),
        pl.col("descendant_id").alias("matched_id"),
        pl.col("min_hops"),
    )

    if any(
        value is not None for value in (spec.step_name, spec.step_number, spec.role)
    ):
        assert membership is not None
        pairs = pairs.join(
            membership.select(pl.col("artifact_id").alias("matched_id")).unique(),
            on="matched_id",
            how="semi",
        )

    if spec.edge_source_role is not None or spec.edge_target_role is not None:
        self_nodes = pl.DataFrame(
            {
                "join_key": start_ids,
                "node_id": start_ids,
                "min_hops": [0] * len(start_ids),
            },
            schema={"join_key": pl.String, "node_id": pl.String, "min_hops": pl.Int32},
        )
        reached = pl.concat(
            [
                self_nodes,
                trace.select(
                    pl.col("artifact_id").alias("join_key"),
                    pl.col("descendant_id").alias("node_id"),
                    pl.col("min_hops"),
                ),
            ]
        )
        pairs = _filter_pairs_by_edge_roles(
            ctx.store,
            pairs,
            direction="descendant",
            reached_from_start=reached,
            max_depth=spec.max_depth,
            edge_source_role=spec.edge_source_role,
            edge_target_role=spec.edge_target_role,
        )

    if compose_map is not None:
        if pairs.is_empty():
            pairs = empty_pairs
        else:
            pairs = (
                compose_map.join(
                    pairs, left_on="start_id", right_on="join_key", how="inner"
                )
                .group_by("anchor_id", "matched_id")
                .agg(pl.col("min_hops").min())
                .rename({"anchor_id": "join_key"})
            )

    if spec.multi == "error":
        _assert_scalar_cardinality(ctx, alias, pairs)

    return _ResolvedHop(
        alias=alias,
        spec=spec,
        join_col=join_col,
        pairs=pairs,
        step_lookup=step_lookup,
    )


def _build_step_lookup(membership: pl.DataFrame | None) -> pl.DataFrame:
    empty = pl.DataFrame(
        schema={
            "matched_id": pl.String,
            "step_number": pl.Int32,
            "step_name": pl.String,
        }
    )
    if membership is None or membership.is_empty():
        return empty
    return (
        membership.sort("step_number", "role")
        .unique(subset=["artifact_id"], keep="first")
        .select(
            pl.col("artifact_id").alias("matched_id"),
            pl.col("step_number"),
            pl.col("step_name"),
        )
    )


def _assert_scalar_cardinality(
    ctx: _ProjectionContext, alias: str, pairs: pl.DataFrame
) -> None:
    if pairs.is_empty():
        return
    counts = pairs.group_by("join_key").len().filter(pl.col("len") > 1)
    if counts.is_empty():
        return
    offending = sorted(counts["join_key"].to_list())
    sample_anchors = offending[:5]
    sample_pairs = pairs.filter(pl.col("join_key").is_in(sample_anchors))
    conflicting_ids = set(sample_pairs["matched_id"].to_list())

    membership = ctx.run_membership()
    membership_by_id: dict[str, list[tuple[int, str, str]]] = {}
    if not membership.is_empty():
        for row in (
            membership.filter(pl.col("artifact_id").is_in(sorted(conflicting_ids)))
            .select("artifact_id", "step_number", "step_name", "role")
            .unique()
            .sort("step_number", "role")
            .iter_rows()
        ):
            membership_by_id.setdefault(row[0], []).append((row[1], row[2], row[3]))

    origin_by_id: dict[str, int | None] = {}
    missing_from_run = conflicting_ids - set(membership_by_id)
    if missing_from_run:
        for row in (
            ctx.index_df()
            .filter(pl.col("artifact_id").is_in(sorted(missing_from_run)))
            .select("artifact_id", "origin_step_number")
            .iter_rows()
        ):
            origin_by_id[row[0]] = row[1]

    lines: list[str] = []
    for anchor_id in sample_anchors:
        matched_ids = sorted(
            sample_pairs.filter(pl.col("join_key") == anchor_id)["matched_id"].to_list()
        )
        formatted: list[str] = []
        for mid in matched_ids:
            entries = membership_by_id.get(mid)
            if entries:
                locs = ", ".join(
                    f"(step_number={num}, step_name={name!r}, role={role!r})"
                    for num, name, role in entries
                )
            else:
                locs = (
                    f"(origin_step_number={origin_by_id.get(mid)}, "
                    "step_name=None, role=None)"
                )
            formatted.append(f"{mid!r} {locs}")
        lines.append(f"  anchor {anchor_id!r}: [{', '.join(formatted)}]")

    extra = f" (showing 5 of {len(offending)})" if len(offending) > 5 else ""
    msg = (
        f"Lineage projection {alias!r} matched multiple artifacts for "
        f"{len(offending)} anchor(s) under multi='error'{extra}:\n" + "\n".join(lines)
    )
    hint = (
        f"Narrow projection {alias!r} with step_name, step_number, role, "
        "edge_source_role, or edge_target_role, or set multi='rows' or multi='list'."
    )
    raise LineageAmbiguityError(msg, field=alias, hint=hint)


def _bulk_load_names(
    store: ArtifactStore,
    anchor: AnchorSpec,
    anchor_ids: list[str],
    hops: list[_ResolvedHop],
) -> dict[str, str]:
    needed: set[str] = set()
    if anchor.include_name:
        needed.update(anchor_ids)
    for hop in hops:
        if hop.spec.include_name and not hop.pairs.is_empty():
            needed.update(hop.pairs["matched_id"].to_list())
    if not needed:
        return {}
    return store.load_original_names(sorted(needed))


def _should_flatten_metrics(ctx: _ProjectionContext, hop: _ResolvedHop) -> bool:
    """Flatten metric values for explicit metric specs or metric-only matched hops."""
    spec = hop.spec
    if not spec.flatten_metrics or spec.multi == "list":
        return False
    if spec.artifact_type == "metric":
        return True
    if spec.artifact_type is not None or hop.pairs.is_empty():
        return False
    type_map = ctx.type_map()
    matched_ids = set(hop.pairs["matched_id"].to_list())
    return bool(matched_ids) and all(
        type_map.get(mid) == "metric" for mid in matched_ids
    )


def _bulk_load_metrics(
    store: ArtifactStore, hops: list[_ResolvedHop]
) -> dict[str, dict[str, Any]]:
    needed: set[str] = set()
    for hop in hops:
        if hop.flatten_metrics and not hop.pairs.is_empty():
            needed.update(hop.pairs["matched_id"].to_list())
    if not needed:
        return {}
    rows = store.load_metrics_df(sorted(needed))
    payloads: dict[str, dict[str, Any]] = {}
    for artifact_id, content in rows.iter_rows():
        if content is None:
            payloads[artifact_id] = {}
            continue
        raw = json.loads(
            content.decode("utf-8") if isinstance(content, bytes) else content
        )
        if isinstance(raw, dict):
            payloads[artifact_id] = flatten_dict(raw, separator=".")
        else:
            payloads[artifact_id] = {}
    return payloads


def _attach_anchor_extras(
    df: pl.DataFrame,
    ctx: _ProjectionContext,
    anchor: AnchorSpec,
    names_map: Mapping[str, str],
    separator: str,
) -> pl.DataFrame:
    extras: list[pl.Series] = []
    anchor_ids = df["artifact_id"].to_list()
    if anchor.include_name:
        extras.append(
            pl.Series(
                "original_name",
                [names_map.get(aid) for aid in anchor_ids],
                dtype=pl.String,
            )
        )
    meta_keys = _unique_ordered(anchor.metadata_keys)
    if meta_keys:
        meta_map = ctx.metadata_map()
        for key in meta_keys:
            extras.append(
                _series_from_json_values(
                    [meta_map.get(aid, {}).get(key) for aid in anchor_ids],
                    f"meta{separator}{key}",
                )
            )
    return df.with_columns(extras) if extras else df


def _join_hop(
    df: pl.DataFrame,
    *,
    hop: _ResolvedHop,
    ctx: _ProjectionContext,
    names_map: Mapping[str, str],
    metric_payloads: Mapping[str, dict[str, Any]],
    separator: str,
) -> pl.DataFrame:
    alias = hop.alias
    spec = hop.spec
    join_col = hop.join_col
    pairs = hop.pairs.sort("join_key", "min_hops", "matched_id")
    meta_keys = _unique_ordered(spec.metadata_keys)

    if pairs.is_empty():
        return _attach_empty_hop_columns(df, alias, spec, meta_keys, separator)

    matched_ids = pairs["matched_id"].to_list()
    series: list[pl.Series] = [
        pairs["join_key"],
        pl.Series(f"{alias}{separator}artifact_id", matched_ids, dtype=pl.String),
    ]
    if spec.include_name:
        series.append(
            pl.Series(
                f"{alias}{separator}original_name",
                [names_map.get(mid) for mid in matched_ids],
                dtype=pl.String,
            )
        )

    proj = pl.DataFrame(series)
    if spec.include_step:
        assert hop.step_lookup is not None
        step_cols = (
            pairs.select("matched_id")
            .join(hop.step_lookup, on="matched_id", how="left", maintain_order="left")
            .select(
                pl.col("step_number").alias(f"{alias}{separator}step_number"),
                pl.col("step_name").alias(f"{alias}{separator}step_name"),
            )
        )
        proj = proj.with_columns(step_cols)

    if meta_keys:
        meta_map = ctx.metadata_map()
        meta_series = [
            _series_from_json_values(
                [meta_map.get(mid, {}).get(key) for mid in matched_ids],
                f"{alias}{separator}meta{separator}{key}",
            )
            for key in meta_keys
        ]
        proj = proj.with_columns(meta_series)

    if hop.flatten_metrics:
        metric_series = _build_metric_series(
            matched_ids,
            metric_payloads=metric_payloads,
            alias=alias,
            separator=separator,
            metric_names=spec.metric_names,
            reserved_columns=set(proj.columns),
        )
        if metric_series:
            proj = proj.with_columns(metric_series)

    left_is_unique = (
        df[join_col].null_count() == 0 and df[join_col].n_unique() == df.height
    )
    if spec.multi == "list":
        value_cols = [col for col in proj.columns if col != "join_key"]
        list_dtypes = {col: pl.List(proj.schema[col]) for col in value_cols}
        grouped = proj.group_by("join_key", maintain_order=True).agg(
            [pl.col(col) for col in value_cols]
        )
        validate: Literal["1:1", "m:1"] = "1:1" if left_is_unique else "m:1"
        joined = df.join(
            grouped,
            left_on=join_col,
            right_on="join_key",
            how="left",
            validate=validate,
            maintain_order="left",
        )
        return joined.with_columns(
            [
                pl.col(col).fill_null(pl.lit([], dtype=dtype))
                for col, dtype in list_dtypes.items()
            ]
        )

    if spec.multi == "error":
        validate_scalar: Literal["1:1", "m:1"] = "1:1" if left_is_unique else "m:1"
        return df.join(
            proj,
            left_on=join_col,
            right_on="join_key",
            how="left",
            validate=validate_scalar,
            maintain_order="left",
        )

    validate_rows: Literal["1:m", "m:m"] = "1:m" if left_is_unique else "m:m"
    return df.join(
        proj,
        left_on=join_col,
        right_on="join_key",
        how="left",
        validate=validate_rows,
        maintain_order="left",
    )


def _attach_empty_hop_columns(
    df: pl.DataFrame,
    alias: str,
    spec: LineageHopSpec,
    meta_keys: list[str],
    separator: str,
) -> pl.DataFrame:
    exprs: list[pl.Expr] = []
    if spec.multi == "list":
        exprs.append(
            pl.lit([], dtype=pl.List(pl.String)).alias(f"{alias}{separator}artifact_id")
        )
        if spec.include_name:
            exprs.append(
                pl.lit([], dtype=pl.List(pl.String)).alias(
                    f"{alias}{separator}original_name"
                )
            )
        if spec.include_step:
            exprs.append(
                pl.lit([], dtype=pl.List(pl.Int32)).alias(
                    f"{alias}{separator}step_number"
                )
            )
            exprs.append(
                pl.lit([], dtype=pl.List(pl.String)).alias(
                    f"{alias}{separator}step_name"
                )
            )
        for key in meta_keys:
            exprs.append(
                pl.lit([], dtype=pl.List(pl.String)).alias(
                    f"{alias}{separator}meta{separator}{key}"
                )
            )
        return df.with_columns(exprs)

    exprs.append(pl.lit(None, dtype=pl.String).alias(f"{alias}{separator}artifact_id"))
    if spec.include_name:
        exprs.append(
            pl.lit(None, dtype=pl.String).alias(f"{alias}{separator}original_name")
        )
    if spec.include_step:
        exprs.append(
            pl.lit(None, dtype=pl.Int32).alias(f"{alias}{separator}step_number")
        )
        exprs.append(
            pl.lit(None, dtype=pl.String).alias(f"{alias}{separator}step_name")
        )
    for key in meta_keys:
        exprs.append(
            pl.lit(None, dtype=pl.String).alias(
                f"{alias}{separator}meta{separator}{key}"
            )
        )
    if (
        spec.artifact_type in (None, "metric")
        and spec.flatten_metrics
        and spec.metric_names is not None
    ):
        for metric_name in _unique_ordered(spec.metric_names):
            exprs.append(
                pl.lit(None, dtype=pl.Float64).alias(f"{alias}{separator}{metric_name}")
            )
    return df.with_columns(exprs)


def _build_metric_series(
    matched_ids: list[str],
    *,
    metric_payloads: Mapping[str, dict[str, Any]],
    alias: str,
    separator: str,
    metric_names: list[str] | None,
    reserved_columns: set[str],
) -> list[pl.Series]:
    if metric_names is not None:
        ordered_keys = _unique_ordered(metric_names)
    else:
        discovered: set[str] = set()
        for mid in matched_ids:
            discovered.update(metric_payloads.get(mid, ()))
        ordered_keys = sorted(discovered)

    series_list: list[pl.Series] = []
    used_names = set(reserved_columns)
    for key in ordered_keys:
        raw_values = [metric_payloads.get(mid, {}).get(key) for mid in matched_ids]
        cleaned: list[Any] = [
            None if isinstance(v, float) and not math.isfinite(v) else v
            for v in raw_values
        ]
        non_null = [v for v in cleaned if v is not None]
        is_compound = any(isinstance(v, (dict, list)) for v in non_null)
        col_name = (
            f"{alias}{separator}{key}__json"
            if is_compound
            else f"{alias}{separator}{key}"
        )
        if col_name in used_names:
            msg = (
                f"Metric key {key!r} on projection {alias!r} collides with "
                f"column {col_name!r}"
            )
            raise ValueError(msg)
        used_names.add(col_name)
        if is_compound:
            encoded = [
                None
                if v is None
                else json.dumps(
                    v, sort_keys=True, separators=(",", ":"), ensure_ascii=False
                )
                for v in cleaned
            ]
            series_list.append(pl.Series(col_name, encoded, dtype=pl.String))
        else:
            series_list.append(
                _series_from_json_values(cleaned, col_name, empty_dtype=pl.Float64)
            )
    return series_list


def _series_from_json_values(
    values: list[Any],
    name: str,
    *,
    empty_dtype: pl.DataType | type[pl.DataType] = pl.String,
) -> pl.Series:
    cleaned = [
        None if isinstance(v, float) and not math.isfinite(v) else v for v in values
    ]
    non_null = [v for v in cleaned if v is not None]
    if not non_null:
        return pl.Series(name, [None] * len(cleaned), dtype=empty_dtype)
    if any(isinstance(v, (dict, list)) for v in non_null):
        encoded = [
            None
            if v is None
            else (
                json.dumps(v, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
                if isinstance(v, (dict, list))
                else str(v)
            )
            for v in cleaned
        ]
        return pl.Series(name, encoded, dtype=pl.String)
    types = {type(v) for v in non_null}
    if types == {bool}:
        return pl.Series(name, cleaned, dtype=pl.Boolean)
    if types == {int} and all(
        _INT64_MIN <= cast(int, v) <= _INT64_MAX for v in non_null
    ):
        return pl.Series(name, cleaned, dtype=pl.Int64)
    if types <= {int, float} and float in types:
        floats: list[float | None] = []
        for v in cleaned:
            if v is None:
                floats.append(None)
                continue
            try:
                converted = float(v)
            except OverflowError:
                return pl.Series(
                    name,
                    [None if item is None else str(item) for item in cleaned],
                    dtype=pl.String,
                )
            floats.append(converted if math.isfinite(converted) else None)
        return pl.Series(name, floats, dtype=pl.Float64)
    if types == {str}:
        return pl.Series(name, cleaned, dtype=pl.String)
    return pl.Series(
        name, [None if v is None else str(v) for v in cleaned], dtype=pl.String
    )
