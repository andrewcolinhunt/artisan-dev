"""Read accepted unit occurrences, outputs, and direct semantic associations."""

from __future__ import annotations

import json
from collections import OrderedDict, defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import cast

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.provenance.occurrence import OccurrenceAddress, OccurrenceArtifacts
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
    BoundaryProjection,
    ProjectedOccurrence,
    RoleOccurrences,
)
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.provenance_rows import (
    frames_to_projection,
    from_local_occurrence_key,
    to_local_occurrence_key,
)
from artisan.storage.core.stored_content import read_stored_content
from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class AcceptedArtifact:
    """Hydrated content with its exact settled-unit occurrence identity."""

    reference: AcceptedOccurrence
    artifact: Artifact


class StoredArtifact(AcceptedArtifact):
    """An accepted occurrence whose content is hydrated lazily on access."""

    def __init__(
        self, reference: AcceptedOccurrence, artifacts: OccurrenceArtifacts
    ) -> None:
        object.__setattr__(self, "reference", reference)
        object.__setattr__(self, "_artifacts", artifacts)

    @property
    def artifact(self) -> Artifact:
        return self._result_artifacts[self.reference.address]

    @property
    def identity(self) -> tuple[str, str]:
        return self._result_artifacts.identity(self.reference.address)

    @property
    def _result_artifacts(self) -> OccurrenceArtifacts:
        return cast(OccurrenceArtifacts, self.__dict__["_artifacts"])

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, AcceptedArtifact):
            return NotImplemented
        return self.reference == other.reference and self.artifact == other.artifact

    __hash__ = AcceptedArtifact.__hash__


@dataclass(frozen=True)
class AcceptedRole:
    role: str
    occurrences: tuple[AcceptedArtifact, ...]


def accepted_roles(
    groups: Iterable[RoleOccurrences],
    artifacts: OccurrenceArtifacts,
    reference: Callable[[OccurrenceAddress], AcceptedOccurrence],
) -> tuple[AcceptedRole, ...]:
    """Bind each output occurrence to its settled unit reference."""
    return tuple(
        AcceptedRole(
            group.role,
            tuple(
                StoredArtifact(reference(address), artifacts)
                for address in group.occurrences
            ),
        )
        for group in groups
    )


def recorded_artifacts(
    occurrences: Iterable[ProjectedOccurrence],
) -> OccurrenceArtifacts:
    """Identify artifacts from records without hydrating content."""
    identities = {
        item.address: (item.artifact_id, item.artifact_type) for item in occurrences
    }

    def refuse(address: OccurrenceAddress) -> Artifact:
        msg = f"The content of artifact {identities[address][0]} was not read"
        raise StoreIntegrityError(msg)

    return OccurrenceArtifacts(identities, refuse)


@dataclass(frozen=True)
class AcceptedResult:
    """Reconstructed settled unit projection and lazy artifact accessor."""

    unit_id: str
    assignment: AssignmentIdentity
    projection: BoundaryProjection
    artifacts: OccurrenceArtifacts
    outputs: tuple[AcceptedRole, ...]
    support: tuple[AcceptedArtifact, ...]
    inputs_by_reference: bool = False

    def output(self, role: str) -> tuple[AcceptedArtifact, ...]:
        """Return accepted occurrences for one output role."""
        for group in self.outputs:
            if group.role == role:
                return group.occurrences
        raise KeyError(role)


@dataclass(frozen=True)
class AssociationQuery:
    """Query direct semantic associations of an accepted output or raw artifact ID."""

    primary: AcceptedOccurrence | str
    artifact_type: str


@dataclass(frozen=True)
class AssociatedArtifact:
    """One directly associated artifact, with producer occurrence when known."""

    artifact_id: str
    reference: AcceptedOccurrence | None = None


class RetainedReader:
    """Read unit outputs, reconstructed projections, and direct associations."""

    def __init__(self, committer: RetainedCommitter) -> None:
        self.committer = committer

    def read_unit(
        self,
        unit_id: str,
        *,
        view: FixedStoreView | None = None,
        recorded: bool = False,
    ) -> AcceptedResult:
        """Read one settled unit's projection and outputs."""
        return self.read_units((unit_id,), view=view, recorded=recorded)[0]

    def read_units(
        self,
        unit_ids: Sequence[str],
        *,
        view: FixedStoreView | None = None,
        recorded: bool = False,
    ) -> tuple[AcceptedResult, ...]:
        """Batch-read settled units using one top-down pinned snapshot."""
        if not unit_ids:
            return ()
        if view is None:
            view = FixedStoreView(self.committer, self.committer.capture_snapshot())
        unique_ids = list(dict.fromkeys(unit_ids))
        units_df = (
            view.scan_raw(TablePath.UNITS)
            .filter(
                pl.col("unit_id").is_in(unique_ids)
                & pl.col("status").is_in(["completed", "reused"])
            )
            .collect()
        )
        units_by_id = {row["unit_id"]: row for row in units_df.iter_rows(named=True)}
        if len(units_by_id) != len(unique_ids):
            missing = set(unique_ids) - set(units_by_id)
            msg = f"Settled unit(s) not found: {sorted(missing)}"
            raise StoreIntegrityError(msg)

        occ_all = (
            view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
            .filter(pl.col("unit_id").is_in(unique_ids))
            .collect()
        )
        edges_all = (
            view.scan_raw(TablePath.PROVENANCE_EDGES)
            .filter(pl.col("unit_id").is_in(unique_ids))
            .collect()
        )
        ctx_all = (
            view.scan_raw(TablePath.PROVENANCE_CONTEXT)
            .filter(pl.col("unit_id").is_in(unique_ids))
            .collect()
        )

        # Resolve producer unit AssignmentIdentities in one bulk query.
        prod_ids = sorted(
            {uid for uid in occ_all["producer_unit_id"].to_list() if uid is not None}
        )
        producer_identities: dict[str, AssignmentIdentity] = {}
        if prod_ids:
            prod_df = (
                view.scan_raw(TablePath.UNITS)
                .filter(pl.col("unit_id").is_in(prod_ids))
                .select("unit_id", "step_run_id", "unit_index")
                .collect()
            )
            for puid, psrid, pindex in prod_df.iter_rows():
                producer_identities[puid] = AssignmentIdentity(
                    step_run_id=psrid, unit_index=int(pindex)
                )

        occ_by_uid = (
            occ_all.partition_by("unit_id", as_dict=True)
            if not occ_all.is_empty()
            else {}
        )
        edges_by_uid = (
            edges_all.partition_by("unit_id", as_dict=True)
            if not edges_all.is_empty()
            else {}
        )
        ctx_by_uid = (
            ctx_all.partition_by("unit_id", as_dict=True)
            if not ctx_all.is_empty()
            else {}
        )

        empty_occ = occ_all.clear()
        empty_edges = edges_all.clear()
        empty_ctx = ctx_all.clear()

        step_ids = sorted({row["step_run_id"] for row in units_by_id.values()})
        curator_steps: set[str] = set()
        if step_ids:
            step_rows = (
                view.scan_raw(TablePath.STEPS)
                .filter(pl.col("step_run_id").is_in(step_ids))
                .select("step_run_id", "recipe_json")
                .unique()
                .collect()
            )
            for srid, rjson in step_rows.iter_rows():
                if rjson and '"kind":"curator"' in rjson:
                    curator_steps.add(srid)

        built: dict[str, AcceptedResult] = {}
        for uid in unique_ids:
            row = units_by_id[uid]
            assignment = AssignmentIdentity(
                step_run_id=row["step_run_id"], unit_index=int(row["unit_index"])
            )
            projection = frames_to_projection(
                assignment_id=assignment.assignment_id,
                input_roles=tuple(json.loads(row["input_roles_json"])),
                output_roles=tuple(json.loads(row["output_roles_json"])),
                edges_df=edges_by_uid.get((uid,), empty_edges),
                occurrences_df=occ_by_uid.get((uid,), empty_occ),
                context_df=ctx_by_uid.get((uid,), empty_ctx),
                producer_identities=producer_identities,
            )
            if recorded:
                artifacts = recorded_artifacts(projection.occurrences)
            else:
                artifacts = _lazy_stored_artifacts(projection, self.committer, view)

            def _make_ref(
                address: OccurrenceAddress,
                _uid: str = uid,
                _assignment: AssignmentIdentity = assignment,
            ) -> AcceptedOccurrence:
                return AcceptedOccurrence(
                    unit_id=_uid, accepted_by=_assignment, address=address
                )

            outputs = accepted_roles(projection.exports, artifacts, _make_ref)
            support = tuple(
                StoredArtifact(_make_ref(addr), artifacts)
                for addr in projection.support
            )
            built[uid] = AcceptedResult(
                unit_id=uid,
                assignment=assignment,
                projection=projection,
                artifacts=artifacts,
                outputs=outputs,
                support=support,
                inputs_by_reference=row["step_run_id"] in curator_steps,
            )
        return tuple(built[uid] for uid in unit_ids)

    def associated(
        self, primary: AcceptedOccurrence, artifact_type: str
    ) -> tuple[AssociatedArtifact, ...]:
        return self.associated_many((AssociationQuery(primary, artifact_type),))[0]

    def associated_many(
        self, queries: Sequence[AssociationQuery]
    ) -> tuple[tuple[AssociatedArtifact, ...], ...]:
        """Find direct semantic associations for a batch of occurrences or artifact IDs."""
        if not queries:
            return ()
        view = FixedStoreView(self.committer, self.committer.capture_snapshot())
        return _associated_many_in_view(queries, view)


_LAZY_CACHE_MAX_BYTES = 16 * 1024 * 1024


def _artifact_approx_bytes(artifact: Artifact) -> int:
    size = getattr(artifact, "size_bytes", None)
    if isinstance(size, int) and size > 0:
        return size
    content = getattr(artifact, "content", None)
    if isinstance(content, (bytes, bytearray)):
        return len(content)
    return 4096


def _lazy_stored_artifacts(
    projection: BoundaryProjection,
    committer: RetainedCommitter,
    view: FixedStoreView,
) -> OccurrenceArtifacts:
    identities = {
        item.address: (item.artifact_id, item.artifact_type)
        for item in projection.occurrences
    }
    cache: OrderedDict[str, tuple[Artifact, int]] = OrderedDict()
    cached_bytes = 0

    def read_one(address: OccurrenceAddress) -> Artifact:
        nonlocal cached_bytes
        artifact_id, artifact_type = identities[address]
        hit = cache.get(artifact_id)
        if hit is not None:
            cache.move_to_end(artifact_id)
            return hit[0]
        loaded = read_stored_content({artifact_id: artifact_type}, committer, view=view)
        if artifact_id not in loaded:
            if artifact_type not in ArtifactTypeDef.get_all():
                msg = f"Artifact type {artifact_type!r} is not registered"
                raise StoreIntegrityError(msg)
            msg = f"Stored content for artifact {artifact_id} is missing"
            raise StoreIntegrityError(msg)
        artifact = loaded[artifact_id]
        size = _artifact_approx_bytes(artifact)
        if size <= _LAZY_CACHE_MAX_BYTES // 2:
            while cache and cached_bytes + size > _LAZY_CACHE_MAX_BYTES:
                _, (_, evicted) = cache.popitem(last=False)
                cached_bytes -= evicted
            cache[artifact_id] = (artifact, size)
            cached_bytes += size
        return artifact

    return OccurrenceArtifacts(identities, read_one)


def _associated_many_in_view(
    queries: Sequence[AssociationQuery], view: FixedStoreView
) -> tuple[tuple[AssociatedArtifact, ...], ...]:
    """Compute direct associations purely over flat units/occurrences/edges tables."""
    units_df = (
        view.scan_raw(TablePath.UNITS)
        .filter(pl.col("status").is_in(["completed", "reused"]))
        .select("unit_id", "step_run_id", "unit_index", "replay_of_unit_id")
        .collect()
    )
    ordinary_units: dict[str, AssignmentIdentity] = {}
    replay_units: set[str] = set()
    for uid, srid, uidx, replay_of in units_df.iter_rows():
        ident = AssignmentIdentity(step_run_id=srid, unit_index=int(uidx))
        if replay_of is not None:
            replay_units.add(uid)
        else:
            ordinary_units[uid] = ident

    ordinary_lazy = pl.LazyFrame(
        {"unit_id": list(ordinary_units)}, schema={"unit_id": pl.String}
    )

    occ_df = (
        view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
        .join(ordinary_lazy, on="unit_id", how="semi")
        .select(
            "unit_id",
            "kind",
            "occurrence_key",
            "artifact_id",
            "artifact_type",
            "producer_unit_id",
            "producer_occurrence_key",
        )
        .collect()
    )
    # Build passthrough/supplier lookup and (unit_id, occurrence_key) -> (artifact_id, artifact_type)
    supplier_of: dict[tuple[str, str], tuple[str, str]] = {}
    occ_info: dict[tuple[str, str], tuple[str, str]] = {}
    raw_input_keys: set[tuple[str, str]] = set()
    for uid, kind, key, aid, atype, puid, pkey in occ_df.iter_rows():
        occ_info[uid, key] = (aid, atype)
        if kind in {"input", "context"}:
            if puid is not None and pkey is not None:
                supplier_of[uid, key] = (puid, pkey)
            else:
                raw_input_keys.add((uid, key))

    # Build direct association edges: (unit_id, source_key) -> [(unit_id, target_key, target_aid, target_type)]
    assoc_df = (
        view.scan_raw(TablePath.PROVENANCE_EDGES)
        .filter(pl.col("relation") == "association")
        .join(ordinary_lazy, on="unit_id", how="semi")
        .select(
            "unit_id",
            "source_key",
            "target_key",
            "target_artifact_id",
            "target_artifact_type",
        )
        .collect()
    )
    # Also find parent edges so we know where passthrough stops (DeclareLineage).
    declared_children: set[tuple[str, str]] = set(
        view.scan_raw(TablePath.PROVENANCE_EDGES)
        .filter(pl.col("relation") == "parent")
        .join(ordinary_lazy, on="unit_id", how="semi")
        .select("unit_id", "target_key")
        .unique()
        .collect()
        .iter_rows()
    )

    canonical_cache: dict[tuple[str, str], tuple[str, str] | None] = {}

    def resolve(node: tuple[str, str]) -> tuple[str, str] | None:
        if node in canonical_cache:
            return canonical_cache[node]
        curr = node
        seen: set[tuple[str, str]] = set()
        while True:
            if curr[0] in replay_units:
                canonical_cache[node] = None
                return None
            if curr in seen:
                break
            seen.add(curr)
            sup = supplier_of.get(curr)
            if sup is not None and curr not in declared_children:
                curr = sup
            else:
                break
        canonical_cache[node] = curr
        return curr

    # Index associations by canonical source occurrence.
    by_occ: dict[tuple[str, str], dict[str, list[tuple[str, str]]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for uid, skey, tkey, _taid, ttype in assoc_df.iter_rows():
        c_src = resolve((uid, skey))
        c_tgt = resolve((uid, tkey))
        if c_src is None or c_tgt is None:
            continue
        members = by_occ[c_src][ttype]
        if c_tgt not in members:
            members.append(c_tgt)

    # Resolve each query's primary (canonical occurrence or fallback artifact_id string).
    resolved_primaries: list[tuple[str, str] | str] = []
    id_queries: set[str] = set()
    for query in queries:
        if isinstance(query.primary, str):
            resolved_primaries.append(query.primary)
            id_queries.add(query.primary)
        else:
            ref = query.primary
            if ref.unit_id in replay_units:
                msg = "Diagnostic producers are excluded from ordinary association discovery"
                raise StoreIntegrityError(msg)
            node = (
                ref.unit_id,
                to_local_occurrence_key(ref.address, ref.accepted_by.assignment_id),
            )
            canonical = resolve(node)
            if canonical is None:
                msg = "Diagnostic producers are excluded from ordinary association discovery"
                raise StoreIntegrityError(msg)
            if canonical in raw_input_keys:
                aid = occ_info[canonical][0]
                resolved_primaries.append(aid)
                id_queries.add(aid)
            else:
                resolved_primaries.append(canonical)

    by_id: dict[tuple[str, str], tuple[AssociatedArtifact, ...]] = {}
    if id_queries:
        direct_edges = (
            view.artifact_edges(direct=True)
            .filter(pl.col("source_artifact_id").is_in(sorted(id_queries)))
            .select("source_artifact_id", "target_artifact_type", "target_artifact_id")
            .unique()
            .collect()
        )
        grouped: dict[tuple[str, str], list[str]] = defaultdict(list)
        for src_id, tgt_type, tgt_id in direct_edges.iter_rows():
            grouped[(src_id, tgt_type)].append(tgt_id)
        for key, tgt_ids in grouped.items():
            by_id[key] = tuple(
                AssociatedArtifact(artifact_id=aid, reference=None)
                for aid in sorted(set(tgt_ids))
            )

    results: list[tuple[AssociatedArtifact, ...]] = []
    for query, primary in zip(queries, resolved_primaries, strict=True):
        if isinstance(primary, str):
            results.append(by_id.get((primary, query.artifact_type), ()))
        else:
            targets = by_occ.get(primary, {}).get(query.artifact_type, ())
            items: list[AssociatedArtifact] = []
            for t_uid, t_key in targets:
                t_aid = occ_info[(t_uid, t_key)][0]
                t_ident = ordinary_units[t_uid]
                t_addr = from_local_occurrence_key(t_key, t_ident.assignment_id)
                items.append(
                    AssociatedArtifact(
                        artifact_id=t_aid,
                        reference=AcceptedOccurrence(
                            unit_id=t_uid, accepted_by=t_ident, address=t_addr
                        ),
                    )
                )
            results.append(tuple(items))
    return tuple(results)
