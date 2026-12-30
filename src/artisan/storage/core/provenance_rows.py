"""Flat Polars provenance table encoding, decoding, and reuse copy."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

import polars as pl

from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
    BoundaryInputAttribution,
    BoundaryProjection,
    FrozenAssociation,
    FrozenBoundaryContext,
    FrozenConstant,
    FrozenReferences,
    OccurrenceRelation,
    ProjectedOccurrence,
    RoleOccurrences,
)
from artisan.storage.core.table_schemas import (
    PROVENANCE_CONTEXT_SCHEMA,
    PROVENANCE_EDGES_SCHEMA,
    PROVENANCE_OCCURRENCES_SCHEMA,
)

_EMPTY_SENTINEL = ""


def to_local_occurrence_key(address: OccurrenceAddress, assignment_id: str) -> str:
    """Encode an OccurrenceAddress relative to its unit so reused units share keys."""
    inv = address.invocation_id
    if inv == assignment_id:
        local_inv = "$"
    elif inv.startswith(f"{assignment_id}/"):
        local_inv = "$" + inv[len(assignment_id) :]
    else:
        local_inv = inv
    return json.dumps([local_inv, address.role, address.index], separators=(",", ":"))


def from_local_occurrence_key(key: str, assignment_id: str) -> OccurrenceAddress:
    """Decode a unit-local occurrence_key back into an OccurrenceAddress."""
    local_inv, role, index = json.loads(key)
    if local_inv == "$":
        inv = assignment_id
    elif isinstance(local_inv, str) and local_inv.startswith("$/"):
        inv = assignment_id + local_inv[1:]
    else:
        inv = local_inv
    return OccurrenceAddress(invocation_id=inv, role=role, index=index)


def projection_to_frames(
    projection: BoundaryProjection,
    *,
    unit_id: str,
    step_run_id: str,
    assignment_id: str,
    inputs_only: bool = False,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Encode a BoundaryProjection into flat (edges, occurrences, context) DataFrames.

    When ``inputs_only=True`` (for failed units), emits only ``"input"`` and
    ``"context"`` occurrences plus ``provenance/context`` rows.
    """
    inventory = {item.address: item for item in projection.occurrences}
    attribution = {
        item.boundary: item.producer for item in projection.input_attribution
    }

    def local(addr: OccurrenceAddress) -> str:
        return to_local_occurrence_key(addr, assignment_id)

    occ_rows: list[dict[str, Any]] = []
    input_addresses: set[OccurrenceAddress] = set()
    for group in projection.boundary_inputs:
        for pos, addr in enumerate(group.occurrences):
            input_addresses.add(addr)
            item = inventory[addr]
            prod = attribution.get(addr)
            occ_rows.append(
                {
                    "unit_id": unit_id,
                    "step_run_id": step_run_id,
                    "kind": "input",
                    "role": group.role,
                    "position": pos,
                    "occurrence_key": local(addr),
                    "artifact_id": item.artifact_id,
                    "artifact_type": item.artifact_type,
                    "producer_unit_id": None if prod is None else prod.unit_id,
                    "producer_occurrence_key": (
                        None
                        if prod is None
                        else to_local_occurrence_key(
                            prod.address, prod.accepted_by.assignment_id
                        )
                    ),
                }
            )

    context_addrs = sorted(
        projection.boundary_addresses() - input_addresses,
        key=local,
    )
    for pos, addr in enumerate(context_addrs):
        item = inventory[addr]
        prod = attribution.get(addr)
        occ_rows.append(
            {
                "unit_id": unit_id,
                "step_run_id": step_run_id,
                "kind": "context",
                "role": addr.role,
                "position": pos,
                "occurrence_key": local(addr),
                "artifact_id": item.artifact_id,
                "artifact_type": item.artifact_type,
                "producer_unit_id": None if prod is None else prod.unit_id,
                "producer_occurrence_key": (
                    None
                    if prod is None
                    else to_local_occurrence_key(
                        prod.address, prod.accepted_by.assignment_id
                    )
                ),
            }
        )

    if not inputs_only:
        for group in projection.exports:
            for pos, addr in enumerate(group.occurrences):
                item = inventory[addr]
                occ_rows.append(
                    {
                        "unit_id": unit_id,
                        "step_run_id": step_run_id,
                        "kind": "output",
                        "role": group.role,
                        "position": pos,
                        "occurrence_key": local(addr),
                        "artifact_id": item.artifact_id,
                        "artifact_type": item.artifact_type,
                        "producer_unit_id": None,
                        "producer_occurrence_key": None,
                    }
                )
        for pos, addr in enumerate(projection.support):
            item = inventory[addr]
            occ_rows.append(
                {
                    "unit_id": unit_id,
                    "step_run_id": step_run_id,
                    "kind": "support",
                    "role": None,
                    "position": pos,
                    "occurrence_key": local(addr),
                    "artifact_id": item.artifact_id,
                    "artifact_type": item.artifact_type,
                    "producer_unit_id": None,
                    "producer_occurrence_key": None,
                }
            )

    edge_rows: list[dict[str, Any]] = []
    if not inputs_only:
        for relation_name, edges in (
            ("parent", projection.parents),
            ("association", projection.associations),
            ("reference", projection.references),
        ):
            for edge in edges:
                src = inventory[edge.source]
                tgt = inventory[edge.target]
                edge_rows.append(
                    {
                        "unit_id": unit_id,
                        "step_run_id": step_run_id,
                        "relation": relation_name,
                        "source_key": local(edge.source),
                        "target_key": local(edge.target),
                        "source_artifact_id": src.artifact_id,
                        "target_artifact_id": tgt.artifact_id,
                        "source_artifact_type": src.artifact_type,
                        "target_artifact_type": tgt.artifact_type,
                        "source_role": edge.source.role,
                        "target_role": edge.target.role,
                    }
                )

    ctx_rows: list[dict[str, Any]] = []
    fc = projection.frozen_context
    for assoc in fc.associations:
        pkey = local(assoc.primary)
        if not assoc.members:
            ctx_rows.append(
                {
                    "unit_id": unit_id,
                    "step_run_id": step_run_id,
                    "kind": "association",
                    "primary_key": pkey,
                    "artifact_type": assoc.artifact_type,
                    "member_key": _EMPTY_SENTINEL,
                }
            )
        else:
            for member in assoc.members:
                ctx_rows.append(
                    {
                        "unit_id": unit_id,
                        "step_run_id": step_run_id,
                        "kind": "association",
                        "primary_key": pkey,
                        "artifact_type": assoc.artifact_type,
                        "member_key": local(member),
                    }
                )
    for ref in fc.references:
        skey = local(ref.source)
        if not ref.members:
            ctx_rows.append(
                {
                    "unit_id": unit_id,
                    "step_run_id": step_run_id,
                    "kind": "reference",
                    "primary_key": skey,
                    "artifact_type": None,
                    "member_key": _EMPTY_SENTINEL,
                }
            )
        else:
            for member in ref.members:
                ctx_rows.append(
                    {
                        "unit_id": unit_id,
                        "step_run_id": step_run_id,
                        "kind": "reference",
                        "primary_key": skey,
                        "artifact_type": None,
                        "member_key": local(member),
                    }
                )
        for parent in ref.direct_parents:
            ctx_rows.append(
                {
                    "unit_id": unit_id,
                    "step_run_id": step_run_id,
                    "kind": "reference_direct_parent",
                    "primary_key": skey,
                    "artifact_type": None,
                    "member_key": local(parent),
                }
            )
    for const in fc.constants:
        ckey = json.dumps([list(const.call_path), const.role], separators=(",", ":"))
        if not const.occurrences:
            ctx_rows.append(
                {
                    "unit_id": unit_id,
                    "step_run_id": step_run_id,
                    "kind": "constant",
                    "primary_key": ckey,
                    "artifact_type": None,
                    "member_key": _EMPTY_SENTINEL,
                }
            )
        else:
            for occ in const.occurrences:
                ctx_rows.append(
                    {
                        "unit_id": unit_id,
                        "step_run_id": step_run_id,
                        "kind": "constant",
                        "primary_key": ckey,
                        "artifact_type": None,
                        "member_key": local(occ),
                    }
                )

    edges_df = pl.DataFrame(edge_rows, schema=PROVENANCE_EDGES_SCHEMA, orient="row")
    occ_df = pl.DataFrame(occ_rows, schema=PROVENANCE_OCCURRENCES_SCHEMA, orient="row")
    ctx_df = pl.DataFrame(ctx_rows, schema=PROVENANCE_CONTEXT_SCHEMA, orient="row")
    return edges_df, occ_df, ctx_df


def frames_to_projection(
    *,
    assignment_id: str,
    input_roles: tuple[str, ...],
    output_roles: tuple[str, ...],
    edges_df: pl.DataFrame,
    occurrences_df: pl.DataFrame,
    context_df: pl.DataFrame,
    producer_identities: Mapping[str, AssignmentIdentity],
) -> BoundaryProjection:
    """Reconstruct a lossless BoundaryProjection from flat provenance frames."""
    addr_cache: dict[str, OccurrenceAddress] = {}

    def restore(key: str) -> OccurrenceAddress:
        addr = addr_cache.get(key)
        if addr is None:
            addr = from_local_occurrence_key(key, assignment_id)
            addr_cache[key] = addr
        return addr

    occ_by_addr: dict[OccurrenceAddress, ProjectedOccurrence] = {}
    inputs_by_role: dict[str, list[tuple[int, OccurrenceAddress]]] = {
        role: [] for role in input_roles
    }
    exports_by_role: dict[str, list[tuple[int, OccurrenceAddress]]] = {
        role: [] for role in output_roles
    }
    support_items: list[tuple[int, OccurrenceAddress]] = []
    attribution_by_addr: dict[OccurrenceAddress, AcceptedOccurrence | None] = {}

    for row in occurrences_df.iter_rows(named=True):
        addr = restore(row["occurrence_key"])
        occ_by_addr.setdefault(
            addr,
            ProjectedOccurrence(
                address=addr,
                artifact_id=row["artifact_id"],
                artifact_type=row["artifact_type"],
            ),
        )
        kind = row["kind"]
        if kind in {"input", "context"}:
            prod_uid = row["producer_unit_id"]
            if prod_uid is not None:
                prod_ident = producer_identities[prod_uid]
                prod_addr = from_local_occurrence_key(
                    row["producer_occurrence_key"], prod_ident.assignment_id
                )
                attribution_by_addr[addr] = AcceptedOccurrence(
                    unit_id=prod_uid,
                    accepted_by=prod_ident,
                    address=prod_addr,
                )
            else:
                attribution_by_addr.setdefault(addr, None)
            if kind == "input":
                inputs_by_role.setdefault(row["role"], []).append(
                    (int(row["position"]), addr)
                )
        elif kind == "output":
            exports_by_role.setdefault(row["role"], []).append(
                (int(row["position"]), addr)
            )
        elif kind == "support":
            support_items.append((int(row["position"]), addr))

    boundary_inputs = tuple(
        RoleOccurrences(
            role=role,
            occurrences=tuple(addr for _, addr in sorted(inputs_by_role[role])),
        )
        for role in input_roles
    )
    exports = tuple(
        RoleOccurrences(
            role=role,
            occurrences=tuple(addr for _, addr in sorted(exports_by_role[role])),
        )
        for role in output_roles
    )
    support = tuple(addr for _, addr in sorted(support_items))

    parents: list[OccurrenceRelation] = []
    associations: list[OccurrenceRelation] = []
    references: list[OccurrenceRelation] = []
    for row in edges_df.iter_rows(named=True):
        rel = OccurrenceRelation(
            source=restore(row["source_key"]), target=restore(row["target_key"])
        )
        if row["relation"] == "parent":
            parents.append(rel)
        elif row["relation"] == "association":
            associations.append(rel)
        elif row["relation"] == "reference":
            references.append(rel)

    parents.sort(key=lambda rel: (rel.source.key, rel.target.key))
    associations.sort(key=lambda rel: (rel.source.key, rel.target.key))
    references.sort(key=lambda rel: (rel.source.key, rel.target.key))

    assoc_groups: dict[tuple[str, str], list[OccurrenceAddress]] = {}
    ref_members: dict[str, list[OccurrenceAddress]] = {}
    ref_parents: dict[str, list[OccurrenceAddress]] = {}
    const_groups: dict[str, list[OccurrenceAddress]] = {}

    for row in context_df.iter_rows(named=True):
        kind = row["kind"]
        pkey = row["primary_key"]
        mkey = row["member_key"]
        if kind == "association":
            bucket = assoc_groups.setdefault((pkey, row["artifact_type"]), [])
            if mkey != _EMPTY_SENTINEL:
                bucket.append(restore(mkey))
        elif kind == "reference":
            bucket = ref_members.setdefault(pkey, [])
            if mkey != _EMPTY_SENTINEL:
                bucket.append(restore(mkey))
        elif kind == "reference_direct_parent":
            ref_members.setdefault(pkey, [])
            if mkey != _EMPTY_SENTINEL:
                ref_parents.setdefault(pkey, []).append(restore(mkey))
        elif kind == "constant":
            bucket = const_groups.setdefault(pkey, [])
            if mkey != _EMPTY_SENTINEL:
                bucket.append(restore(mkey))

    frozen_context = FrozenBoundaryContext(
        associations=tuple(
            FrozenAssociation(
                primary=restore(pkey),
                artifact_type=atype,
                members=tuple(sorted(members, key=lambda addr: addr.key)),
            )
            for (pkey, atype), members in sorted(
                assoc_groups.items(), key=lambda kv: (restore(kv[0][0]).key, kv[0][1])
            )
        ),
        references=tuple(
            FrozenReferences(
                source=restore(skey),
                members=tuple(sorted(members, key=lambda addr: addr.key)),
                direct_parents=tuple(
                    sorted(ref_parents.get(skey, ()), key=lambda addr: addr.key)
                ),
            )
            for skey, members in sorted(
                ref_members.items(), key=lambda kv: restore(kv[0]).key
            )
        ),
        constants=tuple(
            FrozenConstant(
                call_path=tuple(json.loads(ckey)[0]),
                role=json.loads(ckey)[1],
                occurrences=tuple(sorted(members, key=lambda addr: addr.key)),
            )
            for ckey, members in sorted(
                const_groups.items(),
                key=lambda kv: (
                    min((m.key for m in kv[1]), default=""),
                    tuple(json.loads(kv[0])[0]),
                    json.loads(kv[0])[1],
                ),
            )
        ),
    )

    ordered_boundary_addrs: list[OccurrenceAddress] = []
    seen_boundary: set[OccurrenceAddress] = set()
    for group in boundary_inputs:
        for addr in group.occurrences:
            if addr not in seen_boundary:
                seen_boundary.add(addr)
                ordered_boundary_addrs.append(addr)
    for addr in sorted(
        (a for a in attribution_by_addr if a not in seen_boundary),
        key=lambda a: a.key,
    ):
        seen_boundary.add(addr)
        ordered_boundary_addrs.append(addr)
    input_attribution = tuple(
        BoundaryInputAttribution(boundary=addr, producer=attribution_by_addr[addr])
        for addr in ordered_boundary_addrs
        if addr in attribution_by_addr
    )
    ordered_addresses: list[OccurrenceAddress] = list(ordered_boundary_addrs)
    seen_addrs: set[OccurrenceAddress] = set(ordered_boundary_addrs)
    for group in exports:
        for addr in group.occurrences:
            if addr not in seen_addrs:
                seen_addrs.add(addr)
                ordered_addresses.append(addr)
    for addr in support:
        if addr not in seen_addrs:
            seen_addrs.add(addr)
            ordered_addresses.append(addr)
    for addr in sorted(
        (a for a in occ_by_addr if a not in seen_addrs), key=lambda a: a.key
    ):
        seen_addrs.add(addr)
        ordered_addresses.append(addr)
    ordered_occurrences = tuple(occ_by_addr[addr] for addr in ordered_addresses)

    return BoundaryProjection(
        boundary_inputs=boundary_inputs,
        input_attribution=input_attribution,
        occurrences=ordered_occurrences,
        exports=exports,
        support=support,
        parents=tuple(parents),
        associations=tuple(associations),
        references=tuple(references),
        frozen_context=frozen_context,
    )


def remap_reused_provenance(
    *,
    source_edges: pl.DataFrame,
    source_outputs: pl.DataFrame,
    target_unit_id: str,
    target_step_run_id: str,
    target_boundary: BoundaryProjection,
    target_assignment_id: str,
    key_remap: Mapping[str, str] | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Build copied provenance frames for a cache-hit unit.

    Copies the source unit's edges and output/support occurrences under
    ``target_unit_id``, paired with ``target_boundary``'s own input/context
    occurrences (carrying the target's upstream suppliers) and context rows.
    """
    _, target_in_occ, target_ctx = projection_to_frames(
        target_boundary,
        unit_id=target_unit_id,
        step_run_id=target_step_run_id,
        assignment_id=target_assignment_id,
        inputs_only=True,
    )
    edges = source_edges.with_columns(
        pl.lit(target_unit_id).alias("unit_id"),
        pl.lit(target_step_run_id).alias("step_run_id"),
    )
    outputs = source_outputs.with_columns(
        pl.lit(target_unit_id).alias("unit_id"),
        pl.lit(target_step_run_id).alias("step_run_id"),
    )
    if key_remap:
        non_identity = {k: v for k, v in key_remap.items() if k != v}
        if non_identity:
            edges = edges.with_columns(
                pl.col("source_key").replace(non_identity),
                pl.col("target_key").replace(non_identity),
            )
            outputs = outputs.with_columns(
                pl.col("occurrence_key").replace(non_identity),
            )
    occurrences = (
        pl.concat([target_in_occ, outputs]) if not outputs.is_empty() else target_in_occ
    )
    return edges, occurrences, target_ctx
