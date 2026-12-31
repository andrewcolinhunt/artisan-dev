"""Ordered accepted outputs and direct relationships retain exact producers."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.candidate_outputs import prepare_scientific
from fixtures.retained_acceptance import admit_case, commit_receipt, open_committer
from fixtures.retained_readers import Backend, admit_read_case
from fixtures.retained_results import RetainedCase, _derive, boundary_artifact

from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.composites.plan import ExecutionRecipe, OutputContract
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
    BoundaryInputAttribution,
    BoundaryProjection,
    FrozenAssociation,
    FrozenBoundaryContext,
)
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.retained_reader import (
    AcceptedArtifact,
    AcceptedResult,
    RetainedReader,
)


def _output(result: AcceptedResult, role: str) -> tuple[AcceptedArtifact, ...]:
    return next(group.occurrences for group in result.outputs if group.role == role)


def _assert_same_projection(
    actual: BoundaryProjection, expected: BoundaryProjection
) -> None:
    assert actual.boundary_inputs == expected.boundary_inputs
    assert actual.exports == expected.exports
    assert actual.support == expected.support
    assert actual.frozen_context == expected.frozen_context
    assert set(actual.occurrences) == set(expected.occurrences)
    assert set(actual.input_attribution) == set(expected.input_attribution)
    assert set(actual.parents) == set(expected.parents)
    assert set(actual.associations) == set(expected.associations)
    assert set(actual.references) == set(expected.references)


@pytest.mark.parametrize("kind", ["file", "appendable", "alias", "empty"])
def test_retained_reader_hydrates_public_support_and_empty_membership(
    raw_backend_fs: Backend, tmp_path: Path, kind: str
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, receipt = admit_case(committer, tmp_path / "worker", kind=kind)
    commit_receipt(committer, receipt)
    reader = RetainedReader(committer)
    result = reader.read_unit(receipt.delivery.delivery_id)
    _assert_same_projection(result.projection, case.projection)
    assert tuple(group.role for group in result.outputs) == tuple(
        group.role for group in case.projection.exports
    )
    assert (
        tuple(item.reference.address for item in result.support)
        == case.projection.support
    )
    for group in case.projection.exports:
        assert (
            tuple(item.reference.address for item in _output(result, group.role))
            == group.occurrences
        )
    if kind in {"file", "appendable"}:
        assert len(result.support) == 2
        for item in result.support:
            item.artifact.verify_external_content(fs=fs)


def test_direct_associations_follow_exact_cross_assignment_alias_chains(
    raw_backend_fs: Backend, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    reader = RetainedReader(committer)
    artifact = boundary_artifact()
    graph = OccurrenceGraph()
    source = graph.add_input("data", artifact)
    first = _derive(graph, "first", artifact, [source])
    other = _derive(graph, "other", artifact, [source])
    seed = RetainedCase(
        graph.project({"data": [first, other, first]}, {"data": OutputSpec()}),
        {source: artifact},
        {first: artifact, other: artifact},
    )
    _, seed_receipt = admit_read_case(committer, seed, step_run_id="a" * 32)
    commit_receipt(committer, seed_receipt)
    selected = _output(reader.read_unit(seed_receipt.delivery.delivery_id), "data")
    primary, unrelated = selected[0].reference, selected[1].reference

    def add_result(
        step: str, producer: AcceptedOccurrence, score: int | None
    ) -> AcceptedArtifact:
        local = OccurrenceGraph(boundary_invocation=f"input-{step}")
        slot = local.add_input("data", artifact)
        attribution = (BoundaryInputAttribution(boundary=slot, producer=producer),)
        if score is None:
            output, artifacts = slot, {}
        else:
            metric = MetricArtifact.draft({"score": score}, "metric.json", 7).finalize()
            output = _derive(local, "measure", metric, [slot])
            artifacts = {output: metric}
        case = RetainedCase(
            local.project(
                {"result": [output]},
                {"result": OutputSpec()},
                input_attribution=attribution,
            ),
            {slot: artifact},
            artifacts,
        )
        _, receipt = admit_read_case(committer, case, step_run_id=step * 32)
        commit_receipt(committer, receipt)
        return _output(reader.read_unit(receipt.delivery.delivery_id), "result")[0]

    metric = add_result("b", primary, 1)
    frozen_graph = OccurrenceGraph(boundary_invocation="snapshot")
    slot = frozen_graph.add_input("data", artifact)
    dependency = frozen_graph.add_context_input(
        OccurrenceAddress(invocation_id="snapshot", role="associated", index=0),
        metric.artifact,
    )
    frozen = FrozenBoundaryContext(
        associations=(
            FrozenAssociation(
                primary=slot, artifact_type="metric", members=(dependency,)
            ),
        )
    )
    snapshot = RetainedCase(
        frozen_graph.project(
            {"data": [slot]},
            {"data": OutputSpec()},
            frozen_context=frozen,
            input_attribution=(
                BoundaryInputAttribution(boundary=slot, producer=primary),
                BoundaryInputAttribution(
                    boundary=dependency, producer=metric.reference
                ),
            ),
        ),
        {slot: artifact, dependency: metric.artifact},
        {},
    )
    _, snapshot_receipt = admit_read_case(committer, snapshot, step_run_id="e" * 32)
    commit_receipt(committer, snapshot_receipt)
    passthrough = add_result("c", primary, None)
    later = add_result("d", passthrough.reference, 2)
    found = reader.associated(primary, "metric")
    assert {item.reference for item in found} == {metric.reference, later.reference}
    assert {
        item.reference for item in reader.associated(passthrough.reference, "metric")
    } == {metric.reference, later.reference}
    assert reader.associated(unrelated, "metric") == ()
    snapshot_proj = reader.read_unit(snapshot_receipt.delivery.delivery_id).projection
    assert snapshot_proj.frozen_context == frozen
    assert snapshot_proj.frozen_context.associated(slot, "metric") == (dependency,)
    assert not snapshot_proj.associations


def test_collapsed_derivation_shortcuts_do_not_create_associations(
    raw_backend_fs: Backend,
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    graph = OccurrenceGraph()
    artifact = boundary_artifact()
    source = graph.add_input("data", artifact)
    hidden = _derive(graph, "hidden", artifact, [source])
    metric = MetricArtifact.draft({"score": 1}, "metric.json", 7).finalize()
    final = _derive(graph, "measure", metric, [hidden])
    case = RetainedCase(
        graph.project(
            {"data": [source], "metric": [final]},
            {"data": OutputSpec(), "metric": OutputSpec()},
        ),
        {source: artifact},
        {final: metric},
    )
    assert [(edge.source, edge.target) for edge in case.projection.parents] == [
        (source, final)
    ]
    assert not case.projection.associations
    _, receipt = admit_read_case(committer, case, step_run_id="a" * 32)
    commit_receipt(committer, receipt)
    reader = RetainedReader(committer)
    primary = _output(reader.read_unit(receipt.delivery.delivery_id), "data")[
        0
    ].reference
    assert reader.associated(primary, "metric") == ()


def _optional_case(membership: str) -> tuple[RetainedCase, ExecutionRecipe]:
    graph = OccurrenceGraph()
    artifact = boundary_artifact()
    source = graph.add_input("data", artifact)
    specs = {role: OutputSpec(required=False) for role in ("optional", "other")}
    exports = (
        {}
        if membership == "omitted"
        else {"optional": []}
        if membership == "empty"
        else {"other": [], "optional": [source, source]}
    )
    case = RetainedCase(graph.project(exports, specs), {source: artifact}, {})
    recipe = case.recipe.model_copy(
        update={
            "outputs": tuple(
                OutputContract(
                    role=role,
                    artifact_type="csv",
                    required=False,
                    parent_kind=None,
                    parent_roles=(),
                )
                for role in specs
            ),
        }
    )
    return case, recipe


@pytest.mark.parametrize("second", ["present", "empty", "omitted"])
def test_step_outputs_use_declared_role_order_and_allow_unit_omissions(
    raw_backend_fs: Backend, second: str
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    reader = RetainedReader(committer)
    omitted_case, recipe = _optional_case("omitted")
    second_case, _ = _optional_case(second)
    results, prepared, receipts = prepare_scientific(
        committer,
        omitted_case,
        step_run_id="a" * 32,
        count=1,
        siblings=(second_case,),
        admit=False,
    )
    results.tracker.start_running(
        prepared.step_run_id,
        recipe=recipe,
        software_digest=prepared.software_digest,
        total_units=len(receipts),
    )
    for receipt, case in zip(receipts, (omitted_case, second_case), strict=True):
        commit_receipt(committer, receipt)
        result = reader.read_unit(receipt.delivery.delivery_id)
        assert tuple(group.role for group in result.outputs) == tuple(
            case.projection.export_roles()
        )
    # Publish step with the explicit 2-role recipe so declared role order is preserved.
    results.publish_step_result(
        prepared.step_run_id,
        recipe=recipe,
        failures={},
        duration_seconds=0.0,
        failure_policy=prepared.failure_policy,
    )
    outputs = read_current_step_outputs(committer, prepared.step_run_id)
    assert tuple(group.role for group in outputs) == ("optional", "other")
    assert len(outputs[0].occurrences) == (2 if second == "present" else 0)
    assert not outputs[1].occurrences
