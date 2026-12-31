"""Unit tests for flat Polars provenance table encoding and reuse remapping."""

from __future__ import annotations

import polars as pl
import pytest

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
from artisan.storage.core.provenance_rows import (
    frames_to_projection,
    from_local_occurrence_key,
    projection_to_frames,
    remap_reused_provenance,
    to_local_occurrence_key,
)


def _hex(ch: str) -> str:
    return ch * 32


def _rich_projection() -> tuple[BoundaryProjection, str, dict[str, AssignmentIdentity]]:
    """Build a BoundaryProjection exercising every edge, occurrence, and context kind."""
    assignment_id = "step1-unit0"
    producer_identity = AssignmentIdentity(
        step_run_id=_hex("0"),
        unit_index=0,
    )
    producer_uid = _hex("f")
    in_a = OccurrenceAddress(invocation_id=assignment_id, role="dataset", index=0)
    in_b = OccurrenceAddress(invocation_id=assignment_id, role="dataset", index=1)
    ctx_m = OccurrenceAddress(
        invocation_id=producer_identity.assignment_id, role="metric", index=0
    )
    ctx_ref = OccurrenceAddress(
        invocation_id=producer_identity.assignment_id, role="ref", index=0
    )
    ctx_const = OccurrenceAddress(
        invocation_id=producer_identity.assignment_id, role="const", index=0
    )
    out_0 = OccurrenceAddress(
        invocation_id=f"{assignment_id}/transform", role="output", index=0
    )
    out_1 = OccurrenceAddress(
        invocation_id=f"{assignment_id}/score", role="metric", index=0
    )
    sup_0 = OccurrenceAddress(
        invocation_id=f"{assignment_id}/helper", role="aux", index=0
    )

    projection = BoundaryProjection(
        boundary_inputs=(
            RoleOccurrences(role="dataset", occurrences=(in_a, in_b)),
            RoleOccurrences(role="optional", occurrences=()),
        ),
        input_attribution=(
            BoundaryInputAttribution(
                boundary=in_a,
                producer=AcceptedOccurrence(
                    unit_id=producer_uid,
                    accepted_by=producer_identity,
                    address=OccurrenceAddress(
                        invocation_id=producer_identity.assignment_id,
                        role="datasets",
                        index=0,
                    ),
                ),
            ),
            BoundaryInputAttribution(boundary=in_b, producer=None),
            BoundaryInputAttribution(
                boundary=ctx_const,
                producer=AcceptedOccurrence(
                    unit_id=producer_uid,
                    accepted_by=producer_identity,
                    address=ctx_const,
                ),
            ),
            BoundaryInputAttribution(
                boundary=ctx_m,
                producer=AcceptedOccurrence(
                    unit_id=producer_uid,
                    accepted_by=producer_identity,
                    address=ctx_m,
                ),
            ),
            BoundaryInputAttribution(boundary=ctx_ref, producer=None),
        ),
        occurrences=(
            ProjectedOccurrence(
                address=in_a, artifact_id=_hex("a"), artifact_type="csv"
            ),
            ProjectedOccurrence(
                address=in_b, artifact_id=_hex("b"), artifact_type="csv"
            ),
            ProjectedOccurrence(
                address=ctx_const, artifact_id=_hex("c"), artifact_type="csv"
            ),
            ProjectedOccurrence(
                address=ctx_m, artifact_id=_hex("d"), artifact_type="metric"
            ),
            ProjectedOccurrence(
                address=ctx_ref, artifact_id=_hex("e"), artifact_type="file_ref"
            ),
            ProjectedOccurrence(
                address=out_0, artifact_id=_hex("1"), artifact_type="csv"
            ),
            ProjectedOccurrence(
                address=out_1, artifact_id=_hex("2"), artifact_type="metric"
            ),
            ProjectedOccurrence(
                address=sup_0, artifact_id=_hex("3"), artifact_type="csv"
            ),
        ),
        exports=(
            RoleOccurrences(role="output", occurrences=(out_0,)),
            RoleOccurrences(role="metric", occurrences=(out_1,)),
            RoleOccurrences(role="empty_out", occurrences=()),
        ),
        support=(sup_0,),
        parents=(
            OccurrenceRelation(source=in_a, target=out_0),
            OccurrenceRelation(source=out_0, target=out_1),
        ),
        associations=(OccurrenceRelation(source=out_0, target=out_1),),
        references=(
            OccurrenceRelation(source=out_0, target=ctx_ref),
            OccurrenceRelation(source=out_0, target=sup_0),
        ),
        frozen_context=FrozenBoundaryContext(
            associations=(
                FrozenAssociation(
                    primary=in_a, artifact_type="metric", members=(ctx_m,)
                ),
                FrozenAssociation(primary=in_b, artifact_type="metric", members=()),
            ),
            references=(
                FrozenReferences(
                    source=in_a, members=(ctx_ref,), direct_parents=(ctx_m,)
                ),
                FrozenReferences(source=in_b, members=(), direct_parents=()),
            ),
            constants=(
                FrozenConstant(call_path=("child",), role="template", occurrences=()),
                FrozenConstant(
                    call_path=("child", "leaf"), role="seed", occurrences=(ctx_const,)
                ),
            ),
        ),
    )
    return projection, assignment_id, {producer_uid: producer_identity}


@pytest.mark.parametrize(
    ("invocation_id", "expected_local"),
    [
        ("assign-1", "$"),
        ("assign-1/sub/leaf", "$/sub/leaf"),
        ("other-unit/node", "other-unit/node"),
    ],
)
def test_local_occurrence_key_roundtrip(
    invocation_id: str, expected_local: str
) -> None:
    address = OccurrenceAddress(invocation_id=invocation_id, role="out", index=2)
    encoded = to_local_occurrence_key(address, "assign-1")
    assert f'"{expected_local}"' in encoded
    assert from_local_occurrence_key(encoded, "assign-1") == address


def test_projection_to_frames_roundtrip_with_all_context_and_empty_sentinels() -> None:
    projection, assignment_id, producers = _rich_projection()
    edges_df, occ_df, ctx_df = projection_to_frames(
        projection,
        unit_id="unit-1",
        step_run_id="step-1",
        assignment_id=assignment_id,
    )
    rebuilt = frames_to_projection(
        assignment_id=assignment_id,
        input_roles=("dataset", "optional"),
        output_roles=("output", "metric", "empty_out"),
        edges_df=edges_df,
        occurrences_df=occ_df,
        context_df=ctx_df,
        producer_identities=producers,
    )
    assert rebuilt == projection


def test_frames_to_projection_invariant_to_row_order() -> None:
    projection, assignment_id, producers = _rich_projection()
    edges_df, occ_df, ctx_df = projection_to_frames(
        projection,
        unit_id="unit-1",
        step_run_id="step-1",
        assignment_id=assignment_id,
    )
    rebuilt = frames_to_projection(
        assignment_id=assignment_id,
        input_roles=("dataset", "optional"),
        output_roles=("output", "metric", "empty_out"),
        edges_df=edges_df.reverse(),
        occurrences_df=occ_df.reverse(),
        context_df=ctx_df.reverse(),
        producer_identities=producers,
    )
    assert rebuilt == projection


def test_projection_to_frames_inputs_only_omits_outputs_and_edges() -> None:
    projection, assignment_id, _ = _rich_projection()
    edges_df, occ_df, ctx_df = projection_to_frames(
        projection,
        unit_id="unit-failed",
        step_run_id="step-1",
        assignment_id=assignment_id,
        inputs_only=True,
    )
    assert edges_df.is_empty()
    assert set(occ_df["kind"].to_list()) == {"input", "context"}
    assert not ctx_df.is_empty()


def test_remap_reused_provenance_copies_edges_and_applies_key_remap() -> None:
    projection, source_assignment_id, producers = _rich_projection()
    producer_assignment_id = next(iter(producers.values())).assignment_id
    src_edges, src_occ, _ = projection_to_frames(
        projection,
        unit_id="unit-src",
        step_run_id="step-src",
        assignment_id=source_assignment_id,
    )
    src_outputs = src_occ.filter(pl.col("kind").is_in(["output", "support"]))

    target_assignment_id = "step2-unit0"
    new_in = OccurrenceAddress(
        invocation_id=target_assignment_id, role="dataset", index=0
    )
    new_ref = OccurrenceAddress(invocation_id="upstream-9", role="ref", index=0)
    target_boundary = BoundaryProjection(
        boundary_inputs=(RoleOccurrences(role="dataset", occurrences=(new_in,)),),
        input_attribution=(
            BoundaryInputAttribution(boundary=new_in, producer=None),
            BoundaryInputAttribution(boundary=new_ref, producer=None),
        ),
        occurrences=(
            ProjectedOccurrence(
                address=new_in, artifact_id=_hex("a"), artifact_type="csv"
            ),
            ProjectedOccurrence(
                address=new_ref, artifact_id=_hex("e"), artifact_type="file_ref"
            ),
        ),
        exports=(),
        support=(),
        parents=(),
        associations=(),
        references=(),
        frozen_context=FrozenBoundaryContext(
            references=(
                FrozenReferences(source=new_in, members=(new_ref,), direct_parents=()),
            ),
        ),
    )

    old_ref_key = to_local_occurrence_key(
        OccurrenceAddress(invocation_id=producer_assignment_id, role="ref", index=0),
        source_assignment_id,
    )
    new_ref_key = to_local_occurrence_key(new_ref, target_assignment_id)

    remapped_edges, remapped_occ, remapped_ctx = remap_reused_provenance(
        source_edges=src_edges,
        source_outputs=src_outputs,
        target_unit_id="unit-reused",
        target_step_run_id="step-reused",
        target_boundary=target_boundary,
        target_assignment_id=target_assignment_id,
        key_remap={old_ref_key: new_ref_key},
    )
    assert set(remapped_edges["unit_id"].to_list()) == {"unit-reused"}
    assert set(remapped_edges["step_run_id"].to_list()) == {"step-reused"}
    ref_edges = remapped_edges.filter(pl.col("relation") == "reference")
    assert set(ref_edges["target_key"].to_list()) == {
        new_ref_key,
        '["$/helper","aux",0]',
    }
    assert set(remapped_occ["unit_id"].to_list()) == {"unit-reused"}
    assert set(remapped_occ["kind"].to_list()) == {
        "input",
        "context",
        "output",
        "support",
    }
    assert remapped_ctx["member_key"].to_list() == [new_ref_key]
