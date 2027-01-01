"""Controller input capture preserves producer scope, closure and scientific batches."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.curator_steps import CuratorStep, run_curator
from fixtures.replay_operations import Increment, TwoIncrements
from fixtures.retained_acceptance import commit_receipt, open_committer
from fixtures.retained_readers import admit_read_case
from fixtures.retained_results import RetainedCase, _derive, retained_case

from artisan.composites.base.compiler import compile_definition
from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.execution.composition import execute_compiled_plan
from artisan.execution.compute.local import LocalExecuteRouter
from artisan.execution.executor import Executor
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.execution.recording.retained_replay import (
    capture_replay_configuration,
    publish_replay_configuration,
)
from artisan.operations.curator.declare_lineage import DeclareLineage
from artisan.operations.curator.merge import Merge
from artisan.orchestration.engine.retained_inputs import (
    UnitInputs,
    prepare_step_inputs,
)
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.retained_replay import prepare_retained_replay
from artisan.schemas import (
    Artifact,
    CSVArtifact,
    ExecutionConfigArtifact,
    FileRefArtifact,
    MetricArtifact,
    OutputSpec,
)
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.composites.plan import (
    ExecutionRecipe,
    InputContract,
    InvocationPolicy,
)
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.assignment import StagedDelivery
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.provenance.occurrence import ReferenceContext, RequiredReference
from artisan.schemas.provenance.projection import (
    BoundaryInputAttribution,
)
from artisan.storage.core.retained_reader import (
    AcceptedArtifact,
    AcceptedResult,
    RetainedReader,
)


def _role(result: AcceptedResult, name: str) -> tuple[AcceptedArtifact, ...]:
    return next(group.occurrences for group in result.outputs if group.role == name)


@pytest.fixture
def reader(tmp_path: Path) -> RetainedReader:
    storage = StorageConfig()
    return RetainedReader(
        open_committer(
            str(tmp_path / "store"), storage.filesystem(), storage, initialize=True
        )
    )


def _csv(value: int = 1, name: str = "input.csv") -> Artifact:
    return CSVArtifact.draft(f"value\n{value}\n".encode(), name).finalize()


def _recipe(
    *roles: str,
    policy: InvocationPolicy | None = None,
    associated: tuple[str, ...] = (),
) -> ExecutionRecipe:
    graph = OccurrenceGraph()
    for role in roles:
        graph.declare_input_role(role)
    base = RetainedCase(graph.project({}, {}), {}, {}).recipe
    return base.model_copy(
        update={
            "inputs": tuple(
                InputContract(
                    role=role,
                    artifact_type="any",
                    required=True,
                    materialize=False,
                    hydrate=True,
                    materialize_as=None,
                    resolve_references=False,
                    with_associated=associated,
                )
                for role in roles
            ),
            "policy": policy or InvocationPolicy(),
        }
    )


def test_unscoped_duplicates_remain_distinct_and_partition_once(
    reader: RetainedReader,
) -> None:
    first, second = _csv(), _csv(2)
    units = prepare_step_inputs(
        _recipe(
            "data",
            policy=InvocationPolicy(
                artifacts_per_unit=5,
                max_artifacts_per_unit=2,
                per_artifact_dispatch=False,
            ),
        ),
        {"data": [first, second, first]},
        step_run_id="a" * 32,
        reader=reader,
    )
    assert [unit.assignment.unit_index for unit in units] == [0, 1]
    assert [len(unit.boundary.input_roles()["data"]) for unit in units] == [2, 1]
    assert all(
        item.producer is None
        for unit in units
        for item in unit.boundary.input_attribution
    )
    together = prepare_step_inputs(
        _recipe("data", policy=InvocationPolicy(artifacts_per_unit=3)),
        {"data": [first, second, first]},
        step_run_id="b" * 32,
        reader=reader,
    )[0]
    members = together.boundary.input_roles()["data"]
    assert len(set(members)) == 3
    assert [together.artifacts[item].artifact_id for item in members] == [
        first.artifact_id,
        second.artifact_id,
        first.artifact_id,
    ]


def test_whole_stream_empty_and_generative_inputs_preserve_presence(
    reader: RetainedReader,
) -> None:
    policy = InvocationPolicy(
        independent_input_streams=True, per_artifact_dispatch=False
    )
    units = prepare_step_inputs(
        _recipe("data", "metrics", policy=policy),
        {"data": [_csv(), _csv(2)], "metrics": []},
        step_run_id="a" * 32,
        reader=reader,
    )
    assert len(units) == 1
    assert len(units[0].boundary.input_roles()["data"]) == 2
    assert units[0].boundary.input_roles()["metrics"] == ()
    optional = _recipe("data", "metrics", policy=policy)
    optional = optional.model_copy(
        update={
            "inputs": (
                optional.inputs[0],
                optional.inputs[1].model_copy(update={"required": False}),
            )
        }
    )
    omitted = prepare_step_inputs(
        optional, {"data": [_csv(), _csv(2)]}, step_run_id="a" * 32, reader=reader
    )[0]
    assert "metrics" not in omitted.boundary.input_roles()
    assert (
        omitted.boundary.input_context_digest != units[0].boundary.input_context_digest
    )
    assert (
        prepare_step_inputs(
            _recipe("data"), {"data": []}, step_run_id="b" * 32, reader=reader
        )
        == ()
    )
    assert (
        len(prepare_step_inputs(_recipe(), {}, step_run_id="c" * 32, reader=reader))
        == 1
    )
    with pytest.raises(ValueError, match="missing required"):
        prepare_step_inputs(_recipe("data"), {}, step_run_id="d" * 32, reader=reader)


def test_pairing_rejects_unequal_zip_and_cross_product_preserves_duplicates(
    reader: RetainedReader,
) -> None:
    first, second = _csv(), _csv(2)
    inputs = {"left": [first, first], "right": [second]}
    with pytest.raises(ValueError, match="equal lengths"):
        prepare_step_inputs(
            _recipe("left", "right"), inputs, step_run_id="a" * 32, reader=reader
        )
    cross = _recipe(
        "left", "right", policy=InvocationPolicy(group_by=GroupByStrategy.CROSS_PRODUCT)
    )
    assert (
        len(prepare_step_inputs(cross, inputs, step_run_id="b" * 32, reader=reader))
        == 2
    )
    assert (
        prepare_step_inputs(
            cross, {"left": [first], "right": []}, step_run_id="c" * 32, reader=reader
        )
        == ()
    )


def test_name_pairing_uses_actual_names_and_rejects_ambiguous_stems(
    reader: RetainedReader,
) -> None:
    recipe = _recipe(
        "left", "right", policy=InvocationPolicy(group_by=GroupByStrategy.NAME)
    )
    values = {
        "left": [_csv(1, "b.csv"), _csv(2, "a.csv")],
        "right": [_csv(3, "a.csv"), _csv(4, "b.csv")],
    }
    units = prepare_step_inputs(recipe, values, step_run_id="a" * 32, reader=reader)
    assert [
        unit.artifacts[unit.boundary.input_roles()["left"][0]].original_name
        for index, unit in enumerate(units)
    ] == ["a", "b"]
    with pytest.raises(ValueError, match="duplicate original_name"):
        prepare_step_inputs(
            recipe,
            {"left": [values["left"][0]] * 2, "right": values["right"]},
            step_run_id="b" * 32,
            reader=reader,
        )


def test_name_pairing_fails_when_no_name_is_in_every_role(
    reader: RetainedReader,
) -> None:
    recipe = _recipe(
        "left", "right", policy=InvocationPolicy(group_by=GroupByStrategy.NAME)
    )
    left = [_csv(value, f"left_{value}.csv") for value in range(5)]
    with pytest.raises(ValueError, match="NAME found no pairs") as raised:
        prepare_step_inputs(
            recipe,
            {"left": left, "right": [_csv(9, "other.csv")]},
            step_run_id="a" * 32,
            reader=reader,
        )
    assert "left has left_0, left_1, left_2 and 2 more" in str(raised.value)
    assert "right has other" in str(raised.value)
    assert (
        prepare_step_inputs(
            recipe, {"left": left, "right": []}, step_run_id="b" * 32, reader=reader
        )
        == ()
    )


def test_unscoped_associations_and_ambiguous_references_fail(
    reader: RetainedReader,
) -> None:
    artifact = _csv()
    with pytest.raises(ValueError, match="producer scope"):
        prepare_step_inputs(
            _recipe("data", associated=("metric",)),
            {"data": [artifact]},
            step_run_id="a" * 32,
            reader=reader,
        )
    config = ExecutionConfigArtifact.draft(
        {"source": {"$artifact": artifact.artifact_id}}, "config.json"
    ).finalize()
    with pytest.raises(ValueError, match="missing or ambiguous"):
        prepare_step_inputs(
            _recipe("config"), {"config": [config]}, step_run_id="b" * 32, reader=reader
        )
    whole = InvocationPolicy(
        independent_input_streams=True, per_artifact_dispatch=False
    )
    with pytest.raises(ValueError, match="missing or ambiguous"):
        prepare_step_inputs(
            _recipe("config", "data", policy=whole),
            {"config": [config], "data": [artifact, artifact]},
            step_run_id="c" * 32,
            reader=reader,
        )
    unit = prepare_step_inputs(
        _recipe("config", "data", policy=whole),
        {"config": [config], "data": [artifact]},
        step_run_id="d" * 32,
        reader=reader,
    )[0]
    capture = unit.boundary.frozen_context.references[0]
    assert capture.members == unit.boundary.input_roles()["data"]
    assert capture.direct_parents == ()
    assert all(item.producer is None for item in unit.boundary.input_attribution)


def _seed(reader: RetainedReader) -> tuple[RetainedCase, StagedDelivery]:
    graph = OccurrenceGraph()
    artifact = _csv()
    root = graph.add_input("data", artifact)
    first = _derive(graph, "first", artifact, [root])
    other = _derive(graph, "other", artifact, [root])
    metric = MetricArtifact.draft({"score": 1}, "score.json").finalize()
    score = _derive(graph, "score", metric, [first])
    case = RetainedCase(
        graph.project(
            {"structures": [first, other], "metrics": [score]},
            {"structures": OutputSpec(), "metrics": OutputSpec()},
        ),
        {root: artifact},
        {first: artifact, other: artifact, score: metric},
    )
    _, receipt = admit_read_case(reader.committer, case, step_run_id="a" * 32)
    commit_receipt(reader.committer, receipt)
    return case, receipt


def test_scoped_associations_capture_empty_and_repeated_positions_exactly(
    reader: RetainedReader,
) -> None:
    _, receipt = _seed(reader)
    result = reader.read_unit(receipt.delivery.delivery_id)
    first, other = _role(result, "structures")
    recipe = _recipe(
        "data", associated=("metric",), policy=InvocationPolicy(artifacts_per_unit=3)
    )
    unit = prepare_step_inputs(
        recipe, {"data": [first, other, first]}, step_run_id="b" * 32, reader=reader
    )[0]
    positions = unit.boundary.input_roles()["data"]
    frozen = unit.boundary.frozen_context
    assert len(set(positions)) == 3
    assert frozen.associated(positions[1], "metric") == ()
    assert frozen.associated(positions[0], "metric") == frozen.associated(
        positions[2], "metric"
    )
    assert len(frozen.associated(positions[0], "metric")) == 1
    assert tuple(item.producer for item in unit.boundary.input_attribution[:3]) == (
        first.reference,
        other.reference,
        first.reference,
    )
    assert not unit.boundary.parents
    assert not unit.boundary.associations


def test_lineage_pairing_uses_occurrences_not_equal_content(
    reader: RetainedReader,
) -> None:
    _, receipt = _seed(reader)
    result = reader.read_unit(receipt.delivery.delivery_id)
    first, other = _role(result, "structures")
    score = _role(result, "metrics")[0]
    recipe = _recipe(
        "structure",
        "metric",
        policy=InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT),
    )
    units = prepare_step_inputs(
        recipe,
        {"structure": [other, first, first], "metric": [score]},
        step_run_id="b" * 32,
        reader=reader,
    )
    assert len(units) == 2
    for unit in units:
        assert unit.boundary.input_attribution[0].producer == first.reference
        assert unit.boundary.input_attribution[1].producer == score.reference


def _direct_references(
    _artifact: Artifact, context: ReferenceContext
) -> tuple[RequiredReference, ...]:
    return tuple(
        RequiredReference(
            address=address,
            artifact_id=context.artifacts[address].artifact_id,
            artifact_type=context.artifacts[address].artifact_type,
        )
        for address in context.direct_parents
    )


def test_reference_closure_preserves_original_parents_without_ancestor_expansion(
    reader: RetainedReader,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        ArtifactTypeDef.get("metric"),
        "required_references",
        staticmethod(_direct_references),
    )
    graph = OccurrenceGraph()
    root_artifact, retained = _csv(), _csv(2)
    root = graph.add_input("data", root_artifact)
    hidden = _derive(graph, "hidden", _csv(3), [root])
    structure = _derive(graph, "final", retained, [hidden])
    metric = MetricArtifact.draft({"score": 2}, "metric.json").finalize()
    annotation = _derive(graph, "annotation", metric, [structure])
    case = RetainedCase(
        graph.project({"metric": [annotation]}, {"metric": OutputSpec()}),
        {root: root_artifact},
        {structure: retained, annotation: metric},
    )
    _, receipt = admit_read_case(reader.committer, case, step_run_id="a" * 32)
    commit_receipt(reader.committer, receipt)
    selected = _role(reader.read_unit(receipt.delivery.delivery_id), "metric")[0]
    unit = prepare_step_inputs(
        _recipe("metric"), {"metric": [selected]}, step_run_id="b" * 32, reader=reader
    )[0]
    capture = unit.boundary.frozen_context.references[0]
    assert capture.members == capture.direct_parents
    assert {artifact.artifact_id for artifact in unit.artifacts.values()} == {
        metric.artifact_id,
        retained.artifact_id,
    }
    assert not unit.boundary.parents
    assert not unit.boundary.associations
    assert len(unit.boundary.input_attribution) == 2
    passthrough = OccurrenceGraph(boundary_invocation=unit.assignment.assignment_id)
    primary = passthrough.add_input("metric", selected.artifact)
    for address, artifact in unit.artifacts.items():
        if address != primary:
            passthrough.add_context_input(address, artifact)
    projected = passthrough.project(
        {"metric": [primary]},
        {"metric": OutputSpec()},
        frozen_context=unit.boundary.frozen_context,
        input_attribution=unit.boundary.input_attribution,
    )
    _, alias = admit_read_case(
        reader.committer,
        RetainedCase(projected, unit.artifacts, {}),
        step_run_id="b" * 32,
    )
    commit_receipt(reader.committer, alias)
    again = prepare_step_inputs(
        _recipe("metric"),
        {"metric": _role(reader.read_unit(alias.delivery.delivery_id), "metric")},
        step_run_id="c" * 32,
        reader=reader,
    )[0]
    capture = again.boundary.frozen_context.references[0]
    assert capture.members == capture.direct_parents
    assert len(again.artifacts) == 2


def test_exact_producer_aliases_share_reference_context_but_keep_consuming_slots(
    reader: RetainedReader,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        ArtifactTypeDef.get("metric"),
        "required_references",
        staticmethod(_direct_references),
    )
    _, receipt = _seed(reader)
    result = reader.read_unit(receipt.delivery.delivery_id)
    first, other = _role(result, "structures")
    metric = _role(result, "metrics")[0]
    whole = InvocationPolicy(
        independent_input_streams=True, per_artifact_dispatch=False
    )
    unit = prepare_step_inputs(
        _recipe("structure", "metric", policy=whole),
        {"structure": [first, first, other], "metric": [metric]},
        step_run_id="b" * 32,
        reader=reader,
    )[0]
    positions = unit.boundary.input_roles()["structure"]
    capture = unit.boundary.frozen_context.references[0]
    assert len(set(positions)) == 3
    assert capture.members == (positions[0],)
    assert capture.direct_parents == (positions[0],)
    assert len(unit.artifacts) == 4
    assert unit.boundary.input_attribution[0].producer == first.reference
    assert unit.boundary.input_attribution[1].producer == first.reference
    assert unit.boundary.input_attribution[2].producer == other.reference


def _boundary_graph(unit: UnitInputs) -> OccurrenceGraph:
    graph = OccurrenceGraph(boundary_invocation=unit.assignment.assignment_id)
    for role, addresses in unit.boundary.input_roles().items():
        for address in addresses:
            assert graph.add_input(role, unit.artifacts[address]) == address
    for address, artifact in unit.artifacts.items():
        if address not in graph.nodes:
            graph.add_context_input(address, artifact)
    return graph


def test_retained_reference_aliases_share_context_after_later_annotation(
    reader: RetainedReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        ArtifactTypeDef.get("metric"),
        "required_references",
        staticmethod(_direct_references),
    )
    _, receipt = _seed(reader)
    result = reader.read_unit(receipt.delivery.delivery_id)
    primary = _role(result, "structures")[0]
    original = _role(result, "metrics")[0]
    recipe = _recipe("data", associated=("metric",))
    before = prepare_step_inputs(
        recipe, {"data": [primary]}, step_run_id="b" * 32, reader=reader
    )[0]
    graph = _boundary_graph(before)
    source = before.boundary.input_roles()["data"][0]
    prior = before.boundary.frozen_context.associated(source, "metric")[0]
    metric = MetricArtifact.draft({"score": 2}, "later.json").finalize()
    annotation = _derive(graph, "annotation", metric, [source, prior])
    case = RetainedCase(
        graph.project(
            {"metric": [annotation], "data": [source]},
            {"metric": OutputSpec(), "data": OutputSpec()},
            frozen_context=before.boundary.frozen_context,
            input_attribution=before.boundary.input_attribution,
        ),
        before.artifacts,
        {annotation: metric},
    )
    _, later = admit_read_case(reader.committer, case, step_run_id="b" * 32)
    commit_receipt(reader.committer, later)
    after = prepare_step_inputs(
        recipe, {"data": [primary]}, step_run_id="c" * 32, reader=reader
    )[0]
    graph = _boundary_graph(after)
    source = after.boundary.input_roles()["data"][0]
    config = ExecutionConfigArtifact.draft(
        {
            "source": {"$artifact": primary.artifact.artifact_id},
            "original": {"$artifact": original.artifact.artifact_id},
            "later": {"$artifact": metric.artifact_id},
        },
        "config.json",
    ).finalize()
    output = _derive(graph, "config", config, [source])
    projection = graph.project(
        {"config": [output]},
        {"config": OutputSpec()},
        frozen_context=after.boundary.frozen_context,
        input_attribution=after.boundary.input_attribution,
    )
    assert len(after.artifacts) == 3
    assert len([edge for edge in projection.references if edge.source == output]) == 3
    assert (
        sum(
            item.producer == original.reference
            for item in after.boundary.input_attribution
        )
        == 1
    )
    alias = _role(reader.read_unit(later.delivery.delivery_id), "data")[0]
    repeated = prepare_step_inputs(
        recipe.model_copy(update={"policy": InvocationPolicy(artifacts_per_unit=2)}),
        {"data": [primary, alias]},
        step_run_id="d" * 32,
        reader=reader,
    )[0]
    positions = repeated.boundary.input_roles()["data"]
    assert len(set(positions)) == 2
    assert len(repeated.artifacts) == 4
    assert tuple(item.producer for item in repeated.boundary.input_attribution[:2]) == (
        primary.reference,
        alias.reference,
    )
    assert repeated.boundary.frozen_context.associated(positions[0], "metric") == (
        repeated.boundary.frozen_context.associated(positions[1], "metric")
    )
    alias_only = prepare_step_inputs(
        recipe, {"data": [alias]}, step_run_id="c" * 32, reader=reader
    )[0]
    assert (
        alias_only.boundary.input_context_digest != after.boundary.input_context_digest
    )


def test_independent_equal_content_referents_remain_ambiguous(
    reader: RetainedReader,
) -> None:
    _, receipt = _seed(reader)
    primary = _role(reader.read_unit(receipt.delivery.delivery_id), "structures")[0]
    first = _measure(reader, primary, "b" * 32)
    second = _measure(reader, primary, "c" * 32)
    assert first.artifact.artifact_id == second.artifact.artifact_id
    assert first.reference != second.reference
    unit = prepare_step_inputs(
        _recipe("data", associated=("metric",)),
        {"data": [primary]},
        step_run_id="d" * 32,
        reader=reader,
    )[0]
    assert len(unit.artifacts) == 4
    graph = _boundary_graph(unit)
    source = unit.boundary.input_roles()["data"][0]
    config = ExecutionConfigArtifact.draft(
        {"metric": {"$artifact": first.artifact.artifact_id}}, "config.json"
    ).finalize()
    output = _derive(graph, "config", config, [source])
    with pytest.raises(ValueError, match="missing or ambiguous"):
        graph.project(
            {"config": [output]},
            {"config": OutputSpec()},
            frozen_context=unit.boundary.frozen_context,
            input_attribution=unit.boundary.input_attribution,
        )


def test_recursive_required_references_are_captured_to_fixed_point(
    reader: RetainedReader,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        ArtifactTypeDef.get("metric"),
        "required_references",
        staticmethod(_direct_references),
    )
    graph = OccurrenceGraph()
    artifact = _csv()
    root = graph.add_input("data", artifact)
    first_artifact = MetricArtifact.draft({"score": 1}, "first.json").finalize()
    first = _derive(graph, "first", first_artifact, [root])
    last_artifact = MetricArtifact.draft({"score": 2}, "last.json").finalize()
    last = _derive(graph, "last", last_artifact, [first])
    case = RetainedCase(
        graph.project({"metric": [last]}, {"metric": OutputSpec()}),
        {root: artifact},
        {first: first_artifact, last: last_artifact},
    )
    _, receipt = admit_read_case(reader.committer, case, step_run_id="a" * 32)
    commit_receipt(reader.committer, receipt)
    unit = prepare_step_inputs(
        _recipe("metric"),
        {"metric": _role(reader.read_unit(receipt.delivery.delivery_id), "metric")},
        step_run_id="b" * 32,
        reader=reader,
    )[0]
    assert len(unit.artifacts) == 3
    assert len(unit.boundary.frozen_context.references) == 2
    assert all(
        item.members == item.direct_parents
        for item in unit.boundary.frozen_context.references
    )


def test_later_associations_do_not_refresh_a_frozen_assignment(
    reader: RetainedReader,
) -> None:
    _, receipt = _seed(reader)
    primary = _role(reader.read_unit(receipt.delivery.delivery_id), "structures")[0]
    recipe = _recipe("data", associated=("metric",))
    original = prepare_step_inputs(
        recipe, {"data": [primary]}, step_run_id="b" * 32, reader=reader
    )[0]
    snapshot = original.boundary.model_dump_json()
    graph = OccurrenceGraph(boundary_invocation="later")
    source = graph.add_input("data", primary.artifact)
    metric = MetricArtifact.draft({"score": 9}, "later.json").finalize()
    output = _derive(graph, "measure", metric, [source])
    case = RetainedCase(
        graph.project(
            {"metric": [output]},
            {"metric": OutputSpec()},
            input_attribution=(
                BoundaryInputAttribution(boundary=source, producer=primary.reference),
            ),
        ),
        {source: primary.artifact},
        {output: metric},
    )
    _, later = admit_read_case(reader.committer, case, step_run_id="c" * 32)
    commit_receipt(reader.committer, later)
    fresh = prepare_step_inputs(
        recipe, {"data": [primary]}, step_run_id="d" * 32, reader=reader
    )[0]
    assert original.boundary.model_dump_json() == snapshot
    assert len(original.boundary.frozen_context.associations[0].members) == 1
    assert len(fresh.boundary.frozen_context.associations[0].members) == 2


@pytest.mark.parametrize("change", ["content", "unit_id"])
def test_selected_producer_evidence_is_rechecked(
    reader: RetainedReader, change: str
) -> None:
    _, receipt = _seed(reader)
    selected = _role(reader.read_unit(receipt.delivery.delivery_id), "structures")[0]
    if change == "content":
        selected = AcceptedArtifact(selected.reference, _csv(9))
    else:
        selected = AcceptedArtifact(
            selected.reference.model_copy(update={"unit_id": "f" * 32}),
            selected.artifact,
        )
    with pytest.raises((ValueError, StoreIntegrityError)):
        prepare_step_inputs(
            _recipe("data"), {"data": [selected]}, step_run_id="b" * 32, reader=reader
        )


def test_compiled_composition_consumes_the_exact_frozen_unit(
    reader: RetainedReader,
) -> None:
    plan = compile_definition(TwoIncrements)
    artifact = MetricArtifact.draft({"value": 3}, "input.json").finalize()
    unit = prepare_step_inputs(
        plan.recipe, {"source": [artifact]}, step_run_id="a" * 32, reader=reader
    )[0]
    with Executor() as executor:
        result = execute_compiled_plan(
            plan,
            {
                role: [unit.artifacts[address] for address in addresses]
                for role, addresses in unit.boundary.input_roles().items()
            },
            executor,
            invocation_id=unit.assignment.assignment_id,
            execute_adapter=lambda *_: LocalExecuteRouter(),
            frozen_context=unit.boundary.frozen_context,
            input_attribution=unit.boundary.input_attribution,
            expected_input_context_digest=unit.boundary.input_context_digest,
        )
    assert result.result.artifacts["metrics"][0].values == {"value": 5}
    assert result.projection.input_context_digest == unit.boundary.input_context_digest


def test_lineage_pairing_rejects_distinct_equal_content_ancestors_at_same_depth(
    reader: RetainedReader,
) -> None:
    graph = OccurrenceGraph()
    artifact = _csv()
    root = graph.add_input("data", artifact)
    first = _derive(graph, "first", artifact, [root])
    second = _derive(graph, "second", artifact, [root])
    metric = MetricArtifact.draft({"score": 1}, "metric.json").finalize()
    output = _derive(graph, "measure", metric, [first, second])
    case = RetainedCase(
        graph.project(
            {"data": [first, second], "metric": [output]},
            {"data": OutputSpec(), "metric": OutputSpec()},
        ),
        {root: artifact},
        {first: artifact, second: artifact, output: metric},
    )
    _, receipt = admit_read_case(reader.committer, case, step_run_id="a" * 32)
    commit_receipt(reader.committer, receipt)
    result = reader.read_unit(receipt.delivery.delivery_id)
    recipe = _recipe(
        "data",
        "metric",
        policy=InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT),
    )
    with pytest.raises(RuntimeError, match="multiple targets"):
        prepare_step_inputs(
            recipe,
            {"data": _role(result, "data"), "metric": _role(result, "metric")},
            step_run_id="b" * 32,
            reader=reader,
        )


def _merge(
    reader: RetainedReader, members: tuple[AcceptedArtifact, ...], *, number: int = 8
) -> CuratorStep:
    return run_curator(reader.committer, Merge, {"data": members}, step_number=number)


def _measure(
    reader: RetainedReader, primary: AcceptedArtifact, step_run_id: str
) -> AcceptedArtifact:
    graph = OccurrenceGraph()
    source = graph.add_input("data", primary.artifact)
    metric = MetricArtifact.draft({"score": 9}, "later.json").finalize()
    output = _derive(graph, "measure", metric, [source])
    case = RetainedCase(
        graph.project(
            {"metric": [output]},
            {"metric": OutputSpec()},
            input_attribution=(
                BoundaryInputAttribution(boundary=source, producer=primary.reference),
            ),
        ),
        {source: primary.artifact},
        {output: metric},
    )
    _, receipt = admit_read_case(reader.committer, case, step_run_id=step_run_id)
    commit_receipt(reader.committer, receipt)
    return _role(reader.read_unit(receipt.delivery.delivery_id), "metric")[0]


def test_curator_required_context_uses_direct_parents_not_selection_sources(
    reader: RetainedReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        ArtifactTypeDef.get("metric"),
        "required_references",
        staticmethod(_direct_references),
    )
    _, receipt = _seed(reader)
    original = _role(reader.read_unit(receipt.delivery.delivery_id), "metrics")[0]
    merged = _merge(reader, (original,)).outputs["merged"][0]
    unit = prepare_step_inputs(
        _recipe("metric", policy=InvocationPolicy(artifacts_per_unit=2)),
        {"metric": [merged, merged]},
        step_run_id="c" * 32,
        reader=reader,
    )[0]
    positions = unit.boundary.input_roles()["metric"]
    assert positions[0] != positions[1]
    captures = unit.boundary.frozen_context.references
    assert len(captures) == 2
    assert captures[0].members == captures[1].members
    assert all(item.members == item.direct_parents for item in captures)
    assert all(
        unit.artifacts[address].artifact_type == "csv"
        for address in captures[0].members
    )
    assert len(unit.artifacts) == 3
    producers = {item.producer for item in unit.boundary.input_attribution}
    assert merged.reference in producers
    assert original.reference not in producers
    assert not unit.boundary.parents
    assert not unit.boundary.associations


def test_curator_config_reference_restores_sibling_without_parent_edge(
    reader: RetainedReader,
) -> None:
    graph = OccurrenceGraph()
    source = graph.add_input("data", _csv())
    payload = _csv(2, "support.csv")
    support = _derive(graph, "support", payload, [source])
    config = ExecutionConfigArtifact.draft(
        {"input": {"$artifact": payload.artifact_id}}, "config.json"
    ).finalize()
    exported = _derive(graph, "config", config, [source])
    case = RetainedCase(
        graph.project({"config": [exported]}, {"config": OutputSpec()}),
        {source: graph.nodes[source].artifact},
        {support: payload, exported: config},
    )
    _, receipt = admit_read_case(reader.committer, case, step_run_id="a" * 32)
    commit_receipt(reader.committer, receipt)
    merged = _merge(
        reader, _role(reader.read_unit(receipt.delivery.delivery_id), "config")
    )
    unit = prepare_step_inputs(
        _recipe("config", associated=("metric",)),
        {"config": merged.outputs["merged"]},
        step_run_id="c" * 32,
        reader=reader,
    )[0]
    capture = unit.boundary.frozen_context.references[0]
    assert len(capture.members) == 1
    assert unit.artifacts[capture.members[0]].artifact_id == payload.artifact_id
    assert capture.direct_parents == ()
    assert unit.boundary.frozen_context.associations[0].members == ()
    assert not unit.boundary.parents
    assert not unit.boundary.associations
    assert len(unit.artifacts) == 2


def test_creator_replay_preserves_curator_input_authority(
    reader: RetainedReader,
) -> None:
    artifact = MetricArtifact.draft({"value": 3}, "source.json").finalize()
    graph = OccurrenceGraph()
    root = graph.add_input("source", artifact)
    case = RetainedCase(
        graph.project({"metric": [root]}, {"metric": OutputSpec()}),
        {root: artifact},
        {},
    )
    _, receipt = admit_read_case(reader.committer, case, step_run_id="a" * 32)
    commit_receipt(reader.committer, receipt)
    merged = _merge(
        reader, _role(reader.read_unit(receipt.delivery.delivery_id), "metric")
    )
    plan = compile_definition(TwoIncrements)
    unit = prepare_step_inputs(
        plan.recipe,
        {"source": merged.outputs["merged"]},
        step_run_id="c" * 32,
        reader=reader,
    )[0]
    with Executor() as executor:
        executed = execute_compiled_plan(
            plan,
            {"source": [artifact]},
            executor,
            invocation_id=unit.assignment.assignment_id,
            execute_adapter=lambda *_: LocalExecuteRouter(),
            frozen_context=unit.boundary.frozen_context,
            input_attribution=unit.boundary.input_attribution,
            expected_input_context_digest=unit.boundary.input_context_digest,
        )
    tracker = RetainedStepTracker(reader.committer, "synthetic-pipeline")
    tracker.create_attempt(
        StepStartRecord(
            step_run_id="c" * 32,
            step_number=7,
            step_name=plan.recipe.definition.name,
            operation_class=(
                f"{plan.recipe.definition.module}.{plan.recipe.definition.qualname}"
            ),
            params_json=plan.recipe.params_json,
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json='["metrics"]',
            output_types_json='{"metrics":"metric"}',
        )
    )
    tracker.start_running(
        "c" * 32, recipe=plan.recipe, software_digest="c" * 64, total_units=1
    )
    _, source = admit_read_case(
        reader.committer,
        RetainedCase(executed.projection, unit.artifacts, executed.retained_artifacts),
        step_run_id="c" * 32,
        recipe=plan.recipe,
    )
    commit_receipt(reader.committer, source)
    publish_replay_configuration(
        capture_replay_configuration(source.delivery.delivery_id, {}),
        delta_root=reader.committer.delta_root,
        fs=reader.committer.fs,
    )
    replay = prepare_retained_replay(
        reader.committer,
        source.delivery.delivery_id,
        registered_definitions={
            (definition.__module__, definition.__qualname__): definition
            for definition in (TwoIncrements, Increment)
        },
        runtime_replacements={},
    )
    assert (
        replay.boundary.input_attribution[0].producer
        == merged.outputs["merged"][0].reference
    )
    assert (
        replay.boundary.input_attribution[0].boundary
        != unit.boundary.input_attribution[0].boundary
    )
    assert (
        replay.boundary.input_attribution[0].producer
        == unit.boundary.input_attribution[0].producer
    )
    with Executor() as executor:
        result = execute_compiled_plan(
            replay.plan,
            {
                role: [replay.artifacts[address] for address in addresses]
                for role, addresses in replay.boundary.input_roles().items()
            },
            executor,
            invocation_id=replay.identity.assignment_id,
            execute_adapter=lambda *_: LocalExecuteRouter(),
            frozen_context=replay.boundary.frozen_context,
            input_attribution=replay.boundary.input_attribution,
            expected_input_context_digest=replay.boundary.input_context_digest,
        )
    assert result.result.artifacts["metrics"][0].values == {"value": 5}


def test_lineage_grouping_follows_curator_authored_edges(
    reader: RetainedReader,
) -> None:
    graph = OccurrenceGraph()
    source = graph.add_input("data", _csv())
    parent = _derive(graph, "parent", _csv(2), [source])
    child = _derive(graph, "child", _csv(3), [source])
    case = RetainedCase(
        graph.project({"data": [parent, child]}, {"data": OutputSpec()}),
        {source: graph.nodes[source].artifact},
        {address: graph.nodes[address].artifact for address in (parent, child)},
    )
    _, receipt = admit_read_case(reader.committer, case, step_run_id="a" * 32)
    commit_receipt(reader.committer, receipt)
    original_parent, original_child = _role(
        reader.read_unit(receipt.delivery.delivery_id), "data"
    )
    declared = run_curator(
        reader.committer,
        DeclareLineage,
        {"parents": (original_parent,), "children": (original_child,)},
        params={"pairing": GroupByStrategy.ZIP},
    )
    selected = declared.outputs["children"][0]
    units = prepare_step_inputs(
        _recipe(
            "parent",
            "child",
            policy=InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT),
        ),
        {"parent": [original_parent], "child": [selected]},
        step_run_id="c" * 32,
        reader=reader,
    )
    assert len(units) == 1
    assert units[0].boundary.input_attribution[0].producer == original_parent.reference
    assert units[0].boundary.input_attribution[1].producer == selected.reference
    assert not units[0].boundary.parents
    assert not units[0].boundary.associations


def test_unrelated_missing_carriers_do_not_block_exact_association_queries(
    reader: RetainedReader, tmp_path: Path
) -> None:
    _, seed = _seed(reader)
    result = reader.read_unit(seed.delivery.delivery_id)
    primary, metric = _role(result, "structures")[0], _role(result, "metrics")[0]
    case = retained_case(tmp_path / "external")
    _, receipt = admit_read_case(reader.committer, case, step_run_id="b" * 32)
    commit_receipt(reader.committer, receipt)
    original = reader.read_unit(receipt.delivery.delivery_id).support[0]
    merged = _merge(reader, (original,)).outputs["merged"][0]
    _measure(reader, merged, "d" * 32)
    assert isinstance(original.artifact, FileRefArtifact)
    reader.committer.fs.rm(original.artifact.path)
    found = reader.associated(primary.reference, "metric")
    assert [item.reference for item in found] == [metric.reference]
    for selected in (original, merged):
        with pytest.raises(ArtifactIntegrityError):
            prepare_step_inputs(
                _recipe("file"),
                {"file": [selected]},
                step_run_id="e" * 32,
                reader=reader,
            )


def test_unrelated_diagnostic_endpoints_do_not_poison_ordinary_associations(
    reader: RetainedReader,
) -> None:
    _, seed = _seed(reader)
    primary = _role(reader.read_unit(seed.delivery.delivery_id), "structures")[0]
    graph = OccurrenceGraph()
    artifact = _csv(2)
    root = graph.add_input("data", artifact)
    case = RetainedCase(
        graph.project({"data": [root]}, {"data": OutputSpec()}),
        {root: artifact},
        {},
    )
    _, receipt = admit_read_case(
        reader.committer, case, step_run_id="b" * 32, replay_of="f" * 32
    )
    commit_receipt(reader.committer, receipt)
    diagnostic = _role(reader.read_unit(receipt.delivery.delivery_id), "data")[0]
    _measure(reader, diagnostic, "c" * 32)
    assert len(reader.associated(primary.reference, "metric")) == 1
    with pytest.raises(StoreIntegrityError, match="Diagnostic producers"):
        reader.associated(diagnostic.reference, "metric")
    selected = prepare_step_inputs(
        _recipe("data"), {"data": [diagnostic]}, step_run_id="d" * 32, reader=reader
    )[0]
    assert selected.boundary.input_attribution[0].producer == diagnostic.reference


def test_shared_unscoped_dependency_is_excluded_from_lineage_selection(
    reader: RetainedReader,
) -> None:
    _, receipt = _seed(reader)
    result = reader.read_unit(receipt.delivery.delivery_id)
    first, other = _role(result, "structures")
    score = _role(result, "metrics")[0]
    policy = InvocationPolicy(
        group_by=GroupByStrategy.ANCESTOR_DESCENDANT,
        shared_input_roles=("reference",),
        artifacts_per_unit=2,
    )
    recipe = _recipe("structure", "metric", "reference", policy=policy)
    dependency = _csv(42)
    units = prepare_step_inputs(
        recipe,
        {
            "reference": [dependency],
            "structure": [other, first, first, first],
            "metric": [score],
        },
        step_run_id="b" * 32,
        reader=reader,
    )
    assert [len(unit.boundary.input_roles()["structure"]) for unit in units] == [2, 1]
    for unit in units:
        roles = unit.boundary.input_roles()
        assert len(roles["reference"]) == 1
        assert (
            unit.artifacts[roles["reference"][0]].artifact_id == dependency.artifact_id
        )
        attribution = {
            item.boundary: item.producer for item in unit.boundary.input_attribution
        }
        assert attribution[roles["reference"][0]] is None
        assert all(
            attribution[address] == first.reference for address in roles["structure"]
        )
        assert all(
            attribution[address] == score.reference for address in roles["metric"]
        )


@pytest.mark.parametrize(
    "strategy",
    [
        GroupByStrategy.ANCESTOR_DESCENDANT,
        GroupByStrategy.COMMON_ANCESTOR,
        GroupByStrategy.NAME,
    ],
)
@pytest.mark.parametrize("artifacts_per_unit", [1, 2])
@pytest.mark.parametrize("count", [1, 3])
def test_single_non_shared_role_skips_pairing_for_lineage_and_name(
    reader: RetainedReader,
    strategy: GroupByStrategy,
    artifacts_per_unit: int,
    count: int,
) -> None:
    policy = InvocationPolicy(
        group_by=strategy,
        shared_input_roles=("reference",),
        artifacts_per_unit=artifacts_per_unit,
    )
    recipe = _recipe("source", "state", "reference", policy=policy)
    recipe = recipe.model_copy(
        update={
            "inputs": (
                recipe.inputs[0],
                recipe.inputs[1].model_copy(update={"required": False}),
                recipe.inputs[2],
            )
        }
    )
    sources = [_csv(index, "same.csv") for index in range(count)]
    dependency = _csv(99, "ref.csv")

    units = prepare_step_inputs(
        recipe,
        {"source": sources, "reference": [dependency]},
        step_run_id="b" * 32,
        reader=reader,
    )

    expected_sizes = [artifacts_per_unit] * (count // artifacts_per_unit)
    if count % artifacts_per_unit:
        expected_sizes.append(count % artifacts_per_unit)
    assert [len(unit.boundary.input_roles()["source"]) for unit in units] == (
        expected_sizes
    )
    assert [
        unit.artifacts[address].artifact_id
        for unit in units
        for address in unit.boundary.input_roles()["source"]
    ] == [item.artifact_id for item in sources]
    for unit in units:
        roles = unit.boundary.input_roles()
        assert "state" not in roles
        assert len(roles["reference"]) == 1
        assert (
            unit.artifacts[roles["reference"][0]].artifact_id == dependency.artifact_id
        )


def _admit_step_roots(
    reader: RetainedReader,
    artifacts: list[Artifact],
    *,
    step_run_id: str,
    step_number: int,
) -> tuple[AcceptedArtifact, ...]:
    graph = OccurrenceGraph()
    roots = [graph.add_input("data", artifact) for artifact in artifacts]
    outputs = [
        _derive(graph, f"item_{index}", artifact, [root])
        for index, (artifact, root) in enumerate(zip(artifacts, roots, strict=True))
    ]
    case = RetainedCase(
        graph.project({"items": outputs}, {"items": OutputSpec()}),
        dict(zip(roots, artifacts, strict=True)),
        dict(zip(outputs, artifacts, strict=True)),
    )
    _, receipt = admit_read_case(
        reader.committer, case, step_run_id=step_run_id, step_number=step_number
    )
    commit_receipt(reader.committer, receipt)
    return _role(reader.read_unit(receipt.delivery.delivery_id), "items")


def _admit_step_children(
    reader: RetainedReader,
    parent_specs: list[tuple[AcceptedArtifact, Artifact]],
    *,
    step_run_id: str,
    step_number: int,
) -> tuple[AcceptedArtifact, ...]:
    graph = OccurrenceGraph()
    inputs = [graph.add_input("parent", parent.artifact) for parent, _ in parent_specs]
    outputs = [
        _derive(graph, f"child_{index}", child, [parent_addr])
        for index, ((_, child), parent_addr) in enumerate(
            zip(parent_specs, inputs, strict=True)
        )
    ]
    case = RetainedCase(
        graph.project(
            {"children": outputs},
            {"children": OutputSpec()},
            input_attribution=tuple(
                BoundaryInputAttribution(boundary=addr, producer=parent.reference)
                for addr, (parent, _) in zip(inputs, parent_specs, strict=True)
            ),
        ),
        {
            addr: parent.artifact
            for addr, (parent, _) in zip(inputs, parent_specs, strict=True)
        },
        {out: child for out, (_, child) in zip(outputs, parent_specs, strict=True)},
    )
    _, receipt = admit_read_case(
        reader.committer, case, step_run_id=step_run_id, step_number=step_number
    )
    commit_receipt(reader.committer, receipt)
    return _role(reader.read_unit(receipt.delivery.delivery_id), "children")


@pytest.mark.parametrize("reverse_order", [False, True])
def test_lineage_pairing_handles_cross_run_step_number_inversion(
    reader: RetainedReader,
    reverse_order: bool,
) -> None:
    ancestors = _admit_step_roots(
        reader,
        [_csv(1, "cfg0.csv"), _csv(2, "cfg1.csv")],
        step_run_id="1" * 32,
        step_number=5,
    )
    descendants = _admit_step_children(
        reader,
        [
            (ancestors[0], _csv(10, "s0.csv")),
            (ancestors[0], _csv(11, "s1.csv")),
            (ancestors[1], _csv(20, "s2.csv")),
        ],
        step_run_id="2" * 32,
        step_number=2,
    )
    dependency = _csv(99, "ref.csv")
    policy = InvocationPolicy(
        group_by=GroupByStrategy.ANCESTOR_DESCENDANT,
        shared_input_roles=("reference",),
        artifacts_per_unit=2,
    )
    recipe = _recipe("config", "state", "reference", policy=policy)
    inputs = (
        {"state": descendants, "config": ancestors, "reference": [dependency]}
        if reverse_order
        else {"config": ancestors, "state": descendants, "reference": [dependency]}
    )

    units = prepare_step_inputs(recipe, inputs, step_run_id="3" * 32, reader=reader)

    assert [len(unit.boundary.input_roles()["config"]) for unit in units] == [2, 1]
    paired_producers = []
    for unit in units:
        roles = unit.boundary.input_roles()
        attribution = {
            item.boundary: item.producer for item in unit.boundary.input_attribution
        }
        assert len(roles["reference"]) == 1
        assert attribution[roles["reference"][0]] is None
        for cfg_addr, state_addr in zip(roles["config"], roles["state"], strict=True):
            paired_producers.append((attribution[cfg_addr], attribution[state_addr]))
    assert paired_producers == [
        (ancestors[0].reference, descendants[0].reference),
        (ancestors[0].reference, descendants[1].reference),
        (ancestors[1].reference, descendants[2].reference),
    ]


def test_lineage_pairing_same_step_reversed_dict_key_order(
    reader: RetainedReader,
) -> None:
    _, receipt = _seed(reader)
    result = reader.read_unit(receipt.delivery.delivery_id)
    first, other = _role(result, "structures")
    score = _role(result, "metrics")[0]
    recipe = _recipe(
        "metric",
        "structure",
        policy=InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT),
    )
    units = prepare_step_inputs(
        recipe,
        {"metric": [score], "structure": [other, first, first]},
        step_run_id="b" * 32,
        reader=reader,
    )
    assert len(units) == 2
    for unit in units:
        roles = unit.boundary.input_roles()
        attribution = {
            item.boundary: item.producer for item in unit.boundary.input_attribution
        }
        assert attribution[roles["structure"][0]] == first.reference
        assert attribution[roles["metric"][0]] == score.reference


def test_lineage_pairing_rejects_bidirectional_ancestry(
    reader: RetainedReader,
) -> None:
    roots = _admit_step_roots(
        reader,
        [_csv(1, "a0.csv"), _csv(2, "b1.csv")],
        step_run_id="1" * 32,
        step_number=0,
    )
    children = _admit_step_children(
        reader,
        [(roots[0], _csv(10, "b0.csv")), (roots[1], _csv(20, "a1.csv"))],
        step_run_id="2" * 32,
        step_number=1,
    )
    recipe = _recipe(
        "left",
        "right",
        policy=InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT),
    )
    with pytest.raises(RuntimeError, match="bidirectional ancestry"):
        prepare_step_inputs(
            recipe,
            {"left": [roots[0], children[1]], "right": [children[0], roots[1]]},
            step_run_id="3" * 32,
            reader=reader,
        )


def test_lineage_pairing_empty_role_and_three_non_shared_roles(
    reader: RetainedReader,
) -> None:
    roots = _admit_step_roots(
        reader, [_csv(1, "a0.csv")], step_run_id="1" * 32, step_number=0
    )
    children = _admit_step_children(
        reader,
        [(roots[0], _csv(2, "b0.csv")), (roots[0], _csv(3, "c0.csv"))],
        step_run_id="2" * 32,
        step_number=1,
    )
    dependency = _csv(99, "ref.csv")
    policy = InvocationPolicy(
        group_by=GroupByStrategy.ANCESTOR_DESCENDANT, shared_input_roles=("reference",)
    )

    two_role_recipe = _recipe("source", "state", "reference", policy=policy)
    assert (
        prepare_step_inputs(
            two_role_recipe,
            {"source": roots, "state": [], "reference": [dependency]},
            step_run_id="3" * 32,
            reader=reader,
        )
        == ()
    )

    three_role_recipe = _recipe("a", "b", "c", "reference", policy=policy)
    with pytest.raises(ValueError, match="exactly two input roles"):
        prepare_step_inputs(
            three_role_recipe,
            {
                "a": [roots[0]],
                "b": [children[0]],
                "c": [children[1]],
                "reference": [dependency],
            },
            step_run_id="4" * 32,
            reader=reader,
        )


def test_common_ancestor_through_filter_merge_and_declare_lineage_barriers(
    reader: RetainedReader,
) -> None:
    """COMMON_ANCESTOR sees through Filter/Merge and respects DeclareLineage barriers."""
    from artisan.operations.curator import Filter

    designs = _admit_step_roots(
        reader,
        [_csv(1, "d0.csv"), _csv(2, "d1.csv")],
        step_run_id="1" * 32,
        step_number=0,
    )
    branch_a = _admit_step_children(
        reader,
        [(designs[0], _csv(10, "a0.csv")), (designs[1], _csv(11, "a1.csv"))],
        step_run_id="2" * 32,
        step_number=1,
    )
    branch_b = _admit_step_children(
        reader,
        [(designs[0], _csv(20, "b0.csv")), (designs[1], _csv(21, "b1.csv"))],
        step_run_id="3" * 32,
        step_number=2,
    )
    # Pass branch_a through Filter and branch_b through Merge in reversed order
    filtered_a = run_curator(
        reader.committer, Filter, {"passthrough": branch_a}, step_number=3
    ).outputs["passthrough"]
    merged_b = _merge(reader, (branch_b[1], branch_b[0]), number=4).outputs["merged"]

    shared = _csv(99, "ref.csv")
    policy = InvocationPolicy(
        group_by=GroupByStrategy.COMMON_ANCESTOR,
        shared_input_roles=("reference",),
    )
    units = prepare_step_inputs(
        _recipe("left", "right", "reference", policy=policy),
        {"left": filtered_a, "right": merged_b, "reference": [shared]},
        step_run_id="5" * 32,
        reader=reader,
    )
    assert len(units) == 2
    paired_ids = [
        (
            unit.artifacts[unit.boundary.input_roles()["left"][0]].artifact_id,
            unit.artifacts[unit.boundary.input_roles()["right"][0]].artifact_id,
        )
        for unit in units
    ]
    assert paired_ids == [
        (branch_a[0].artifact.artifact_id, branch_b[0].artifact.artifact_id),
        (branch_a[1].artifact.artifact_id, branch_b[1].artifact.artifact_id),
    ]

    # DeclareLineage barrier: link designs[0] -> unrelated c_raw => c_decl
    c_raw = _admit_step_roots(
        reader, [_csv(30, "c0.csv")], step_run_id="6" * 32, step_number=5
    )
    c_decl = run_curator(
        reader.committer,
        DeclareLineage,
        {"parents": (designs[0],), "children": c_raw},
        params={"pairing": GroupByStrategy.ZIP},
        step_number=6,
    ).outputs["children"][0]

    ca_recipe = _recipe(
        "left",
        "right",
        policy=InvocationPolicy(group_by=GroupByStrategy.COMMON_ANCESTOR),
    )
    # (other_from_p, c_decl) pairs via designs[0]
    via_declared = prepare_step_inputs(
        ca_recipe,
        {"left": [branch_a[0]], "right": [c_decl]},
        step_run_id="7" * 32,
        reader=reader,
    )
    assert len(via_declared) == 1

    # (p, c_decl) is directed -> rejected by Step 1
    with pytest.raises(ValueError, match="ANCESTOR_DESCENDANT"):
        prepare_step_inputs(
            ca_recipe,
            {"left": [designs[0]], "right": [c_decl]},
            step_run_id="8" * 32,
            reader=reader,
        )

    # (c_raw, c_decl) is directed (c_decl keeps supplier c_raw as parent) -> rejected
    with pytest.raises(ValueError, match="ANCESTOR_DESCENDANT"):
        prepare_step_inputs(
            ca_recipe,
            {"left": [c_raw[0]], "right": [c_decl]},
            step_run_id="9" * 32,
            reader=reader,
        )

    # Unscoped artifact in non-shared role names COMMON_ANCESTOR in the error
    with pytest.raises(
        ValueError,
        match="COMMON_ANCESTOR grouping requires accepted producer scope for every input",
    ):
        prepare_step_inputs(
            ca_recipe,
            {"left": [branch_a[0]], "right": [_csv(77, "unscoped.csv")]},
            step_run_id="a" * 32,
            reader=reader,
        )


def test_prepare_stored_inputs_reuses_explicit_input_for_associated_artifact() -> None:
    from artisan.orchestration.engine.pipeline_inputs import StoredInput
    from artisan.orchestration.engine.retained_inputs import prepare_stored_inputs
    from artisan.schemas.provenance.occurrence import ReferenceContext
    from artisan.storage.core.retained_reader import AssociationQuery

    primary = _csv(1, "primary.csv")
    associated_metric = MetricArtifact.draft({"score": 1}, "score.json").finalize()
    extra_metric = MetricArtifact.draft({"score": 2}, "extra.json").finalize()
    recipe = _recipe("source", "context", associated=("metric",))
    primary_input = StoredInput(primary.artifact_id, "csv")
    assoc_input = StoredInput(associated_metric.artifact_id, "metric")

    unit = prepare_stored_inputs(
        {"source": [primary_input], "context": [assoc_input]},
        recipe,
        {
            AssociationQuery(primary.artifact_id, "metric"): (
                associated_metric.artifact_id,
                extra_metric.artifact_id,
            ),
            AssociationQuery(associated_metric.artifact_id, "metric"): (),
        },
        step_run_id="9" * 32,
    )

    source_addr = unit.boundary.input_roles()["source"][0]
    context_addr = unit.boundary.input_roles()["context"][0]
    assoc_entries = unit.boundary.frozen_context.associations
    source_assoc = next(a for a in assoc_entries if a.primary == source_addr)
    assert source_assoc.members[0] == context_addr
    assert source_assoc.members[1].invocation_id.endswith("/context")

    # Associated artifact already present in inputs must appear only once in occurrences.
    assoc_addrs = [
        item.address
        for item in unit.boundary.occurrences
        if item.artifact_id == associated_metric.artifact_id
    ]
    assert assoc_addrs == [context_addr]

    artifacts = {
        item.address: (
            primary
            if item.artifact_id == primary.artifact_id
            else associated_metric
            if item.artifact_id == associated_metric.artifact_id
            else extra_metric
        )
        for item in unit.boundary.occurrences
    }
    resolved = ReferenceContext(artifacts).referent(associated_metric.artifact_id)
    assert resolved is not None
    assert resolved.address == context_addr
