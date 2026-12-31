"""Explicit contracts survive admission, native execution, cache and replay."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fixtures.input_contract_operations import (
    OffsetGenerator,
    OptionalLineageOffset,
    SharedOffset,
    metric,
    named_metric,
)
from fixtures.pipeline_store import pipeline_store

from artisan.orchestration import replay_execution
from artisan.orchestration.engine.retained_execution_query import (
    read_retained_execution_membership,
)
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.storage.core.execution_source import (
    UnitExecutionSource,
    read_execution_source,
    reconstruct_unit_input_boundary,
)
from artisan.storage.core.retained_reader import AcceptedResult, RetainedReader

from .conftest import _SerialNativePipelineRunner, create_native_pipeline

pytestmark = pytest.mark.integration


def _role_outputs(accepted: AcceptedResult, role: str):
    return next(group.occurrences for group in accepted.outputs if group.role == role)


def test_shared_input_and_optional_parents_survive_retained_cache_and_replay(
    tmp_path: Path,
) -> None:
    with create_native_pipeline(
        name="contracts",
        delta_root=tmp_path / "delta",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    ) as pipeline:
        generated = pipeline.submit(OffsetGenerator)
        inputs = {
            "source": [metric(0), metric(1), metric(0)],
            "offset": generated.output("offset"),
            "context": [metric(20), metric(21), metric(22)],
        }
        result = pipeline.run(SharedOffset, inputs=inputs)
        assert result.status == StepStatus.SUCCEEDED, result.error
        assert result.total_count == 2
        store = pipeline_store(pipeline)
        sources = [
            item.source
            for item in read_retained_execution_membership(
                store,
                pipeline_run_id=pipeline.config.pipeline_run_id,
            )
            if item.state.step_run_id == result.step_run_id
        ]
        assert len(sources) == 2
        assert all(
            isinstance(source, UnitExecutionSource) and not source.is_failed
            for source in sources
        )
        original = sources[0]
        reader = RetainedReader(store)
        for source in sources:
            boundary = reconstruct_unit_input_boundary(store, source)
            assert len(boundary.input_roles()["offset"]) == 1
            accepted = reader.read_unit(source.unit_id)
            for item in _role_outputs(accepted, "metrics"):
                parents = [
                    edge.source
                    for edge in accepted.projection.parents
                    if edge.target == item.reference.address
                ]
                assert [
                    parent.index for parent in parents if parent.role == "offset"
                ] == [0]
        cached = pipeline.run(SharedOffset, inputs=inputs)
        assert cached.status == StepStatus.SUCCEEDED, cached.error
        assert cached.disposition == StepDisposition.CACHE_HIT
        changed = pipeline.run(SharedOffset, inputs={**inputs, "offset": [metric(11)]})
        assert changed.status == StepStatus.SUCCEEDED, changed.error
        assert changed.disposition != StepDisposition.CACHE_HIT
    diagnostic = replay_execution(
        original.unit_id,
        delta_root=pipeline.config.delta_root,
        operation=SharedOffset,
        step_runner=_SerialNativePipelineRunner(),
        working_root=tmp_path / "replay-work",
        staging_root=str(tmp_path / "replay-staging"),
    )
    assert diagnostic.step_result.status == StepStatus.SUCCEEDED, (
        diagnostic.step_result.error
    )
    selected = read_execution_source(store, diagnostic.execution_run_id)
    assert isinstance(selected, UnitExecutionSource)
    assert selected.recipe == original.recipe
    assert (
        len(reconstruct_unit_input_boundary(store, selected).input_roles()["offset"])
        == 1
    )
    assert [
        item.artifact.artifact_id
        for item in _role_outputs(reader.read_unit(selected.unit_id), "metrics")
    ] == [
        item.artifact.artifact_id
        for item in _role_outputs(reader.read_unit(original.unit_id), "metrics")
    ]


def test_output_reference_shared_cardinality_fails_before_dispatch(
    tmp_path: Path,
) -> None:
    with create_native_pipeline(
        name="cardinality",
        delta_root=tmp_path / "delta",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    ) as pipeline:
        produced = pipeline.run(
            SharedOffset,
            inputs={"source": [metric(0), metric(1)], "offset": [metric(10)]},
        )
        assert produced.status == StepStatus.SUCCEEDED, produced.error
        rejected = pipeline.run(
            SharedOffset, inputs={"source": [], "offset": produced.output("metrics")}
        )
        assert rejected.status == StepStatus.FAILED
        assert "exactly one occurrence" in str(rejected.error)
        skipped = pipeline.run(
            SharedOffset, inputs={"source": [], "offset": [metric(10)]}
        )
        assert skipped.status == StepStatus.SKIPPED
        assert skipped.total_count == 0


def test_invalid_output_keeps_shared_unit_atomic_and_failed_source_replayable(
    tmp_path: Path,
) -> None:
    from fixtures.input_contract_operations import InvalidSharedOffset

    from artisan.orchestration.retained_replay import prepare_retained_replay

    with create_native_pipeline(
        name="invalid-shared-output",
        delta_root=tmp_path / "delta",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    ) as pipeline:
        result = pipeline.run(
            InvalidSharedOffset,
            inputs={
                "source": [named_metric("A", 0), named_metric("B", 1)],
                "offset": [metric(10)],
                "context": [named_metric("A", 20), named_metric("B", 21)],
            },
        )
        assert result.status == StepStatus.FAILED
        assert result.failed_count == 1
        store = pipeline_store(pipeline)
        assert (
            store.scan_table(TablePath.UNITS)
            .filter(pl.col("status") == "completed")
            .collect()
            .is_empty()
        )
        members = read_retained_execution_membership(
            store, pipeline_run_id=pipeline.config.pipeline_run_id
        )
        assert len(members) == 1
        source = members[0].source
        assert isinstance(source, UnitExecutionSource)
        assert source.is_failed
        prepared = prepare_retained_replay(
            store,
            source.unit_id,
            registered_definitions={
                (
                    InvalidSharedOffset.__module__,
                    InvalidSharedOffset.__qualname__,
                ): InvalidSharedOffset
            },
            runtime_replacements={},
        )
        assert prepared.source == source
        assert len(prepared.boundary.input_roles()["source"]) == 2


def test_cancellation_before_selection_cannot_publish_part_of_a_shared_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.orchestration._unit_step import UnitStep
    from artisan.schemas.execution.assignment import StagedDelivery

    with create_native_pipeline(
        name="cancel-shared-output",
        delta_root=tmp_path / "delta",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    ) as pipeline:
        original_commit = UnitStep._commit_staged_batch
        receipts: list[StagedDelivery] = []

        def cancel(
            step: UnitStep,
            batch: Sequence[tuple[StagedDelivery, Any]],
            failures: Any,
            unit_metadata: Any,
        ) -> None:
            receipts.extend(receipt for receipt, _ in batch)
            pipeline.cancel()
            original_commit(step, batch, failures, unit_metadata)

        monkeypatch.setattr(UnitStep, "_commit_staged_batch", cancel)
        result = pipeline.run(
            SharedOffset,
            inputs={
                "source": [named_metric("A", 0), named_metric("A", 1)],
                "offset": [metric(10)],
                "context": [named_metric("A", 20), named_metric("A", 21)],
            },
        )
        assert result.status == StepStatus.CANCELLED
        assert len(receipts) == 1
        store = pipeline_store(pipeline)
        units = store.scan_table(TablePath.UNITS).collect()
        assert units.filter(pl.col("status") == "completed").is_empty()
        unit_rows = units.filter(
            (
                pl.col("step_run_id")
                == receipts[0].delivery.attempt.assignment.step_run_id
            )
            & (
                pl.col("unit_index")
                == receipts[0].delivery.attempt.assignment.unit_index
            )
        )
        assert unit_rows["status"].to_list() == ["cancelled"]
        assert read_execution_source(store, receipts[0].delivery.delivery_id) is None


def test_optional_lineage_shared_input_cross_run_cache_and_replay(
    tmp_path: Path,
) -> None:
    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    working_root = tmp_path / "work"

    with create_native_pipeline(
        name="lineage-run-1",
        delta_root=delta_root,
        staging_root=staging_root,
        working_root=working_root,
    ) as run1:
        for _ in range(5):
            spacer = run1.run(OffsetGenerator)
            assert spacer.status == StepStatus.SUCCEEDED, spacer.error
        ancestors = run1.run(
            SharedOffset,
            inputs={
                "source": [metric(1), metric(2), metric(3)],
                "offset": [metric(10)],
            },
        )
        assert ancestors.status == StepStatus.SUCCEEDED, ancestors.error
        assert ancestors.step_number == 5
        run1_id = run1.config.pipeline_run_id

    with create_native_pipeline(
        name="lineage-run-2",
        delta_root=delta_root,
        staging_root=staging_root,
        working_root=working_root,
    ) as run2:
        run1_sources = run2.get_step(
            ancestors.step_number, pipeline_run_id=run1_id
        ).output("metrics")

        one_role_inputs = {"source": run1_sources, "offset": [metric(100)]}
        one_role = run2.run(
            OptionalLineageOffset,
            inputs=one_role_inputs,
            params={"fanout": 2},
        )
        assert one_role.status == StepStatus.SUCCEEDED, one_role.error
        assert one_role.step_number == 0
        assert one_role.total_count == 2

        one_role_cached = run2.run(
            OptionalLineageOffset,
            inputs=one_role_inputs,
            params={"fanout": 2},
        )
        assert one_role_cached.status == StepStatus.SUCCEEDED, one_role_cached.error
        assert one_role_cached.disposition == StepDisposition.CACHE_HIT

        two_role_inputs = {
            "source": run1_sources,
            "state": one_role.output("metrics"),
            "offset": [metric(1000)],
        }
        two_role = run2.run(OptionalLineageOffset, inputs=two_role_inputs)
        assert two_role.status == StepStatus.SUCCEEDED, two_role.error
        assert two_role.step_number == 2
        assert two_role.total_count == 3

        two_role_cached = run2.run(OptionalLineageOffset, inputs=two_role_inputs)
        assert two_role_cached.status == StepStatus.SUCCEEDED, two_role_cached.error
        assert two_role_cached.disposition == StepDisposition.CACHE_HIT

        reversed_inputs = {
            "state": one_role.output("metrics"),
            "source": run1_sources,
            "offset": [metric(2000)],
        }
        reversed_two_role = run2.run(OptionalLineageOffset, inputs=reversed_inputs)
        assert reversed_two_role.status == StepStatus.SUCCEEDED, reversed_two_role.error
        assert reversed_two_role.step_number == 4
        assert reversed_two_role.total_count == 3

        store = pipeline_store(run2)
        reader = RetainedReader(store)
        all_members = read_retained_execution_membership(
            store, pipeline_run_id=run2.config.pipeline_run_id
        )

        one_role_sources = [
            item.source
            for item in all_members
            if item.state.step_run_id == one_role.step_run_id
        ]
        assert len(one_role_sources) == 2
        assert [
            len(reconstruct_unit_input_boundary(store, src).input_roles()["source"])
            for src in one_role_sources
            if isinstance(src, UnitExecutionSource)
        ] == [2, 1]
        for src in one_role_sources:
            assert isinstance(src, UnitExecutionSource)
            roles = reconstruct_unit_input_boundary(store, src).input_roles()
            assert "state" not in roles
            assert len(roles["offset"]) == 1
            accepted = reader.read_unit(src.unit_id)
            for item in _role_outputs(accepted, "metrics"):
                parent_roles = {
                    edge.source.role
                    for edge in accepted.projection.parents
                    if edge.target == item.reference.address
                }
                assert parent_roles == {"source", "offset"}

        expected_pairs = {
            (11, 111),
            (11, 211),
            (12, 112),
            (12, 212),
            (13, 113),
            (13, 213),
        }
        for step_res in (two_role, reversed_two_role):
            step_sources = [
                item.source
                for item in all_members
                if item.state.step_run_id == step_res.step_run_id
            ]
            assert len(step_sources) == 3
            observed_pairs = set()
            for src in step_sources:
                assert isinstance(src, UnitExecutionSource)
                roles = reconstruct_unit_input_boundary(store, src).input_roles()
                assert len(roles["source"]) == 2
                assert len(roles["state"]) == 2
                assert len(roles["offset"]) == 1
                accepted = reader.read_unit(src.unit_id)
                for item in _role_outputs(accepted, "metrics"):
                    observed_pairs.add(
                        (item.artifact.values["source"], item.artifact.values["state"])
                    )
                    parent_roles = {
                        edge.source.role
                        for edge in accepted.projection.parents
                        if edge.target == item.reference.address
                    }
                    assert parent_roles == {"source", "state", "offset"}
            assert observed_pairs == expected_pairs

        one_role_original = one_role_sources[0]
        two_role_original = next(
            item.source
            for item in all_members
            if item.state.step_run_id == two_role.step_run_id
        )
        assert isinstance(one_role_original, UnitExecutionSource)
        assert isinstance(two_role_original, UnitExecutionSource)

    for label, original, expected_roles in (
        ("one-role", one_role_original, {"source", "offset"}),
        ("two-role", two_role_original, {"source", "state", "offset"}),
    ):
        diagnostic = replay_execution(
            original.unit_id,
            delta_root=run2.config.delta_root,
            operation=OptionalLineageOffset,
            step_runner=_SerialNativePipelineRunner(),
            working_root=tmp_path / f"replay-work-{label}",
            staging_root=str(tmp_path / f"replay-staging-{label}"),
        )
        assert diagnostic.step_result.status == StepStatus.SUCCEEDED, (
            diagnostic.step_result.error
        )
        replayed = read_execution_source(store, diagnostic.execution_run_id)
        assert isinstance(replayed, UnitExecutionSource)
        assert replayed.recipe == original.recipe
        replayed_roles = reconstruct_unit_input_boundary(store, replayed).input_roles()
        assert set(replayed_roles) == expected_roles
        assert len(replayed_roles["offset"]) == 1
        assert [
            item.artifact.artifact_id
            for item in _role_outputs(reader.read_unit(replayed.unit_id), "metrics")
        ] == [
            item.artifact.artifact_id
            for item in _role_outputs(reader.read_unit(original.unit_id), "metrics")
        ]
