"""Integration tests for ANCESTOR_DESCENDANT, COMMON_ANCESTOR, and with_associated.

Defines custom operations for ancestry grouping and with_associated specs,
then tests each pattern end-to-end.
"""

from __future__ import annotations

import csv
import os
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import pytest

pytestmark = pytest.mark.integration

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator import Filter
from artisan.operations.examples import DataGenerator, DataTransformer, MetricCalculator
from artisan.schemas import ArtifactResult
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec

from .conftest import (
    count_artifacts_by_step,
    count_executions_by_step,
    create_native_pipeline,
    declared_file_result,
    get_execution_outputs,
    load_artifact_edges,
    prepare_paired_files,
)


class DualInputLineage(OperationDefinition):
    """Dual-input operation using ANCESTOR_DESCENDANT grouping."""

    name = "dual_input_lineage"
    description = "Copy primary CSV inputs (lineage matching)"

    class InputRole(StrEnum):
        primary = "primary"
        secondary = "secondary"

    class OutputRole(StrEnum):
        result = "result"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.primary: InputSpec(artifact_type="csv"),
        InputRole.secondary: InputSpec(artifact_type="metric"),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["primary", "secondary"]},
        ),
    }
    group_by: GroupByStrategy | None = GroupByStrategy.ANCESTOR_DESCENDANT

    runner_resources: RunnerResources = RunnerResources(time_limit="00:10:00")
    batch_strategy: BatchStrategy = BatchStrategy(job_name="dual_input_lineage")

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return prepare_paired_files(inputs)

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        output_dir = inputs.execute_dir
        os.makedirs(output_dir, exist_ok=True)

        primary_files = inputs.inputs.get("primary", [])
        if isinstance(primary_files, (str, Path)):
            primary_files = [primary_files]

        records = []
        for index, pf in enumerate(primary_files):
            pf = Path(pf)
            with open(pf) as fh:
                reader = csv.DictReader(fh)
                headers = [*list(reader.fieldnames or []), "lineage_marker"]
                rows = list(reader)

            out_path = os.path.join(output_dir, f"{pf.stem}_0.csv")
            with open(out_path, "w", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=headers)
                writer.writeheader()
                for row in rows:
                    row["lineage_marker"] = "1"
                    writer.writerow(row)

            records.append(
                {"path": str(out_path), "sources": inputs.inputs["source_ids"][index]}
            )

        return {"records": records}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        return declared_file_result(inputs)


class AssociatedMetricConsumer(OperationDefinition):
    """Single-input operation that reads associated metrics."""

    name = "associated_metric_consumer"
    description = "Read associated metrics for input CSV artifacts"

    class InputRole(StrEnum):
        primary = "primary"

    class OutputRole(StrEnum):
        result = "result"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.primary: InputSpec(
            artifact_type="csv",
            with_associated=("metric",),
        ),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["primary"]},
        ),
    }

    runner_resources: RunnerResources = RunnerResources(time_limit="00:10:00")
    batch_strategy: BatchStrategy = BatchStrategy(job_name="associated_metric_consumer")

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        result = {}
        for i, artifact in enumerate(inputs.input_artifacts["primary"]):
            associated = inputs.associated_artifacts(artifact, "metric")
            result[f"primary_{i}_path"] = str(artifact.materialized_path)
            result[f"primary_{i}_assoc_count"] = len(associated)
            result[f"primary_{i}_id"] = artifact.artifact_id
        result["count"] = len(inputs.input_artifacts["primary"])
        return result

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        output_dir = inputs.execute_dir
        os.makedirs(output_dir, exist_ok=True)

        count = inputs.inputs.get("count", 0)
        records = []
        for i in range(count):
            assoc_count = inputs.inputs.get(f"primary_{i}_assoc_count", 0)
            primary_path = Path(inputs.inputs[f"primary_{i}_path"])

            with open(primary_path) as fh:
                reader = csv.DictReader(fh)
                headers = [*list(reader.fieldnames or []), "assoc_count"]
                rows = list(reader)

            out_path = os.path.join(output_dir, f"{primary_path.stem}_0.csv")
            with open(out_path, "w", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=headers)
                writer.writeheader()
                for row in rows:
                    row["assoc_count"] = str(assoc_count)
                    writer.writerow(row)

            records.append(
                {
                    "path": str(out_path),
                    "sources": {"primary": [inputs.inputs[f"primary_{i}_id"]]},
                }
            )

        return {"records": records}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        return declared_file_result(inputs)


def test_lineage_grouping(pipeline_env: dict[str, str]):
    """ANCESTOR_DESCENDANT grouping: match by directed ancestry."""
    delta_root = pipeline_env["delta_root"]

    pipeline = create_native_pipeline(
        name="test_lineage",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    step0 = pipeline.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    step1 = pipeline.run(
        DataTransformer,
        inputs={"dataset": step0.output("datasets")},
        params={
            "scale_factor": 1.5,
            "noise_amplitude": 0.1,
            "variants": 1,
            "seed": 100,
        },
    )
    step2 = pipeline.run(
        MetricCalculator,
        inputs={"dataset": step1.output("dataset")},
    )

    pipeline.run(
        DualInputLineage,
        inputs={
            "primary": step1.output("dataset"),
            "secondary": step2.output("metrics"),
        },
    )

    result = pipeline.finalize()
    assert result["overall_success"]

    assert count_artifacts_by_step(delta_root, 3) == 2
    assert count_executions_by_step(delta_root, 3) == 2


def test_with_associated(pipeline_env: dict[str, str]):
    """with_associated resolves associated metrics for each input artifact."""
    delta_root = pipeline_env["delta_root"]

    pipeline = create_native_pipeline(
        name="test_associated",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    step0 = pipeline.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    pipeline.run(
        MetricCalculator,
        inputs={"dataset": step0.output("datasets")},
    )

    pipeline.run(
        AssociatedMetricConsumer,
        inputs={"primary": step0.output("datasets")},
    )

    result = pipeline.finalize()
    assert result["overall_success"]

    assert count_artifacts_by_step(delta_root, 2) == 2

    output_ids = get_execution_outputs(delta_root, 2, "result")
    assert len(output_ids) == 2


class DualInputDataLineage(OperationDefinition):
    """Dual-input op accepting two data roles; pairing driven by per-step group_by.

    Used by the sibling-collision regression test, where both primary and
    secondary are CSV artifacts from chained ``DataTransformer`` steps.
    Output bytes concatenate both inputs so each (primary, secondary) pair
    produces a distinct ``artifact_id``.
    """

    name = "dual_input_data_lineage"
    description = "Pair two data inputs with the chosen grouping strategy"

    class InputRole(StrEnum):
        primary = "primary"
        secondary = "secondary"

    class OutputRole(StrEnum):
        result = "result"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.primary: InputSpec(artifact_type="csv"),
        InputRole.secondary: InputSpec(artifact_type="csv"),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["primary", "secondary"]},
        ),
    }

    runner_resources: RunnerResources = RunnerResources(time_limit="00:10:00")
    batch_strategy: BatchStrategy = BatchStrategy(job_name="dual_input_data_lineage")

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return prepare_paired_files(inputs)

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        out_dir = inputs.execute_dir
        os.makedirs(out_dir, exist_ok=True)

        primary_paths = inputs.inputs.get("primary", [])
        secondary_paths = inputs.inputs.get("secondary", [])
        if isinstance(primary_paths, (str, Path)):
            primary_paths = [primary_paths]
        if isinstance(secondary_paths, (str, Path)):
            secondary_paths = [secondary_paths]

        primary = Path(primary_paths[0])
        secondary = Path(secondary_paths[0])
        out_path = Path(out_dir) / f"{primary.stem}__{secondary.stem}.bin"
        out_path.write_bytes(primary.read_bytes() + b"\n---\n" + secondary.read_bytes())
        return {
            "records": [
                {"path": str(out_path), "sources": inputs.inputs["source_ids"][0]}
            ]
        }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        return declared_file_result(inputs)


def test_lineage_grouping_sibling_collision_deterministic(
    pipeline_env: dict[str, str],
):
    """ANCESTOR_DESCENDANT pairs each grandchild with its direct-parent sibling.

    Pipeline shape (the bug case the directional matcher fixes):

        Step 0: DataGenerator(count=1)            → 1 root R
        Step 1: DataTransformer(variants=3) on R  → 3 siblings S_1..S_3
                                                     (each ← R)
        Step 2: DataTransformer(variants=3)
                  on [S_1, S_2, S_3]              → 9 grandchildren G_i_j
                                                     (each ← its S_i)
        Step 3: DualInputDataLineage with
                  group_by=ANCESTOR_DESCENDANT,
                  primary=siblings,
                  secondary=grandchildren        → 9 pairs

    Under the old symmetric matcher, every grandchild shared the root
    R with every sibling, so pair assignment was nondeterministic. The
    directional matcher walks back from each grandchild through its
    one directed-parent sibling, producing deterministic pairings.

    Assertion: every step-3 output has incoming edges from both its
    secondary grandchild AND that grandchild's actual parent sibling
    (not a different sibling sharing only the root).
    """
    delta_root = pipeline_env["delta_root"]

    pipeline = create_native_pipeline(
        name="test_lineage_sibling_collision",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    step0 = pipeline.run(
        DataGenerator,
        params={"count": 1, "seed": 42},
    )
    step1 = pipeline.run(
        DataTransformer,
        inputs={"dataset": step0.output("datasets")},
        params={
            "scale_factor": 1.5,
            "noise_amplitude": 0.1,
            "variants": 3,
            "seed": 100,
        },
    )
    step2 = pipeline.run(
        DataTransformer,
        inputs={"dataset": step1.output("dataset")},
        params={
            "scale_factor": 2.0,
            "noise_amplitude": 0.1,
            "variants": 3,
            "seed": 200,
        },
    )
    pipeline.run(
        DualInputDataLineage,
        inputs={
            "primary": step1.output("dataset"),
            "secondary": step2.output("dataset"),
        },
        group_by=GroupByStrategy.ANCESTOR_DESCENDANT,
    )

    result = pipeline.finalize()
    assert result["overall_success"]

    assert count_executions_by_step(delta_root, 3) == 9
    assert count_artifacts_by_step(delta_root, 3) == 9

    siblings = set(get_execution_outputs(delta_root, 1, "dataset"))
    grandchildren = set(get_execution_outputs(delta_root, 2, "dataset"))
    assert len(siblings) == 3
    assert len(grandchildren) == 9

    grandchild_edges = load_artifact_edges(delta_root, list(grandchildren))
    grandchild_to_parent: dict[str, str] = {}
    for row in grandchild_edges.iter_rows(named=True):
        if row["source_artifact_id"] in siblings:
            grandchild_to_parent[row["target_artifact_id"]] = row["source_artifact_id"]
    assert len(grandchild_to_parent) == 9, (
        "Each grandchild must have exactly one sibling parent edge"
    )

    pair_outputs = get_execution_outputs(delta_root, 3, "result")
    pair_edges = load_artifact_edges(delta_root, pair_outputs)
    by_output: dict[str, dict[str, str]] = {}
    for row in pair_edges.iter_rows(named=True):
        src = row["source_artifact_id"]
        tgt = row["target_artifact_id"]
        if src in siblings:
            by_output.setdefault(tgt, {})["primary"] = src
        elif src in grandchildren:
            by_output.setdefault(tgt, {})["secondary"] = src

    assert len(by_output) == 9
    for output_id, roles in by_output.items():
        assert "primary" in roles, f"output {output_id} missing primary edge"
        assert "secondary" in roles, f"output {output_id} missing secondary edge"
        expected_parent = grandchild_to_parent[roles["secondary"]]
        assert roles["primary"] == expected_parent, (
            f"output {output_id}: secondary grandchild {roles['secondary']} "
            f"was paired with sibling {roles['primary']}, but its actual "
            f"parent sibling is {expected_parent}. The matcher chose a "
            "different sibling — the sibling-collision bug is back."
        )


class DualInputCrossProduct(OperationDefinition):
    """Dual-input op exercising per-step CROSS_PRODUCT override.

    Output bytes concatenate primary CSV + secondary metric JSON so each
    pair produces a distinct ``artifact_id`` (avoids the content-addressed
    collision that bites CROSS_PRODUCT when output bytes only depend on
    one input). Class-level ``group_by`` is ``None`` — the per-step
    override drives pairing.
    """

    name = "dual_input_cross_product"
    description = "Cross-product pair primary CSV with secondary metric"

    class InputRole(StrEnum):
        primary = "primary"
        secondary = "secondary"

    class OutputRole(StrEnum):
        result = "result"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.primary: InputSpec(artifact_type="csv"),
        InputRole.secondary: InputSpec(artifact_type="metric"),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["primary", "secondary"]},
        ),
    }

    runner_resources: RunnerResources = RunnerResources(time_limit="00:10:00")
    batch_strategy: BatchStrategy = BatchStrategy(job_name="dual_input_cross_product")

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return prepare_paired_files(inputs)

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        out_dir = inputs.execute_dir
        os.makedirs(out_dir, exist_ok=True)

        primary_paths = inputs.inputs.get("primary", [])
        secondary_paths = inputs.inputs.get("secondary", [])
        if isinstance(primary_paths, (str, Path)):
            primary_paths = [primary_paths]
        if isinstance(secondary_paths, (str, Path)):
            secondary_paths = [secondary_paths]

        primary = Path(primary_paths[0])
        secondary = Path(secondary_paths[0])
        out_path = Path(out_dir) / f"{primary.stem}__{secondary.stem}.bin"
        out_path.write_bytes(primary.read_bytes() + b"\n---\n" + secondary.read_bytes())
        return {
            "records": [
                {"path": str(out_path), "sources": inputs.inputs["source_ids"][0]}
            ]
        }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        return declared_file_result(inputs)


class DualInputCrossProductClassDefault(DualInputCrossProduct):
    """Same operation but with CROSS_PRODUCT declared at the class level.

    Confirms that the field-default path (post ClassVar → field migration)
    matches the per-step override path.
    """

    name = "dual_input_cross_product_class_default"
    group_by: GroupByStrategy | None = GroupByStrategy.CROSS_PRODUCT


def _build_one_by_three_pipeline(pipeline_env: dict[str, str], name: str):
    """Build a pipeline with steps 0-2 producing 1 primary and 3 secondaries.

    Steps:
        0. DataGenerator(count=1, seed=42)  → 1 primary dataset
        1. DataGenerator(count=3, seed=100) → 3 secondary datasets
        2. MetricCalculator(step1.datasets) → 3 metrics (one per dataset)

    Returns the PipelineManager with step references attached as
    ``.step_primary``, ``.step_metrics`` for the downstream dispatch.
    """
    delta_root = pipeline_env["delta_root"]
    pipeline = create_native_pipeline(
        name=name,
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )
    step_primary = pipeline.run(
        DataGenerator,
        params={"count": 1, "seed": 42},
    )
    step_secondary = pipeline.run(
        DataGenerator,
        params={"count": 3, "seed": 100},
    )
    step_metrics = pipeline.run(
        MetricCalculator,
        inputs={"dataset": step_secondary.output("datasets")},
    )
    pipeline.step_primary = step_primary  # type: ignore[attr-defined]
    pipeline.step_metrics = step_metrics  # type: ignore[attr-defined]
    return pipeline


def _assert_cross_product_provenance(delta_root: str, op_step_number: int) -> None:
    """Shared correctness floor for a 1x3 CROSS_PRODUCT step.

    Asserts:
      - 3 output artifacts, 3 executions for the operation step.
      - The 3 output artifact_ids are distinct (CROSS_PRODUCT output
        collision floor — bytes-depend-on-both-inputs guard).
      - Lineage builds 2 incoming edges per output (one primary, one
        secondary), 6 total.
      - Per-pair edges share an execution ID; the 3 pair execution IDs are
        distinct.
    """
    assert count_artifacts_by_step(delta_root, op_step_number) == 3
    assert count_executions_by_step(delta_root, op_step_number) == 3

    output_ids = get_execution_outputs(delta_root, op_step_number, "result")
    assert len(set(output_ids)) == 3, (
        "CROSS_PRODUCT outputs collided on artifact_id — execute() bytes "
        "must depend on both inputs."
    )

    primary_ids = set(get_execution_outputs(delta_root, 0, "datasets"))
    secondary_ids = set(get_execution_outputs(delta_root, 2, "metrics"))
    assert len(primary_ids) == 1
    assert len(secondary_ids) == 3

    edges = load_artifact_edges(delta_root, output_ids)
    assert edges.height == 6, (
        f"Expected 6 incoming edges (3 outputs x 2 sources), got {edges.height}"
    )

    by_output: dict[str, list[dict]] = {}
    for row in edges.iter_rows(named=True):
        by_output.setdefault(row["target_artifact_id"], []).append(row)
    assert len(by_output) == 3

    pair_execution_ids: set[str] = set()
    for tid, in_edges in by_output.items():
        sources = {e["source_artifact_id"] for e in in_edges}
        assert sources & primary_ids, f"output {tid} missing primary edge"
        assert sources & secondary_ids, f"output {tid} missing secondary edge"

        primary_edge = next(
            e for e in in_edges if e["source_artifact_id"] in primary_ids
        )
        secondary_edge = next(
            e for e in in_edges if e["source_artifact_id"] in secondary_ids
        )
        assert primary_edge["execution_run_id"] is not None
        assert primary_edge["execution_run_id"] == secondary_edge["execution_run_id"]
        pair_execution_ids.add(primary_edge["execution_run_id"])

    assert len(pair_execution_ids) == 3, (
        "CROSS_PRODUCT pairs should have distinct execution IDs"
    )


def test_cross_product_grouping(pipeline_env: dict[str, str]):
    """1x3 CROSS_PRODUCT via per-step ``group_by`` override.

    Asserts artifact count, distinct artifact_ids, correct co-input
    edges with shared execution IDs, and distinct execution IDs across pairs.
    """
    delta_root = pipeline_env["delta_root"]
    pipeline = _build_one_by_three_pipeline(pipeline_env, "test_cross_product")

    pipeline.run(
        DualInputCrossProduct,
        inputs={
            "primary": pipeline.step_primary.output("datasets"),
            "secondary": pipeline.step_metrics.output("metrics"),
        },
        group_by=GroupByStrategy.CROSS_PRODUCT,
    )

    result = pipeline.finalize()
    assert result["overall_success"]
    _assert_cross_product_provenance(delta_root, op_step_number=3)


def test_cross_product_default_preserves_classvar_behavior(
    pipeline_env: dict[str, str],
):
    """An op declaring ``group_by=CROSS_PRODUCT`` at class level produces
    the same provenance structure as the per-step-override path.

    Locks in the backward-compatible-defaults criterion across the
    ClassVar → field migration.
    """
    delta_root = pipeline_env["delta_root"]
    pipeline = _build_one_by_three_pipeline(
        pipeline_env, "test_cross_product_class_default"
    )

    pipeline.run(
        DualInputCrossProductClassDefault,
        inputs={
            "primary": pipeline.step_primary.output("datasets"),
            "secondary": pipeline.step_metrics.output("metrics"),
        },
    )

    result = pipeline.finalize()
    assert result["overall_success"]
    _assert_cross_product_provenance(delta_root, op_step_number=3)


class DualInputName(OperationDefinition):
    """Dual-input op pairing two data streams by ``original_name`` stem.

    Output bytes concatenate the two inputs so each pair produces a
    distinct ``artifact_id``.
    """

    name = "dual_input_name"
    description = "Name-paired join of two independent data streams"

    class InputRole(StrEnum):
        from_a = "from_a"
        from_b = "from_b"

    class OutputRole(StrEnum):
        result = "result"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.from_a: InputSpec(artifact_type="csv"),
        InputRole.from_b: InputSpec(artifact_type="csv"),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["from_a", "from_b"]},
        ),
    }
    group_by: GroupByStrategy | None = GroupByStrategy.NAME

    runner_resources: RunnerResources = RunnerResources(time_limit="00:10:00")
    batch_strategy: BatchStrategy = BatchStrategy(job_name="dual_input_name")

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return prepare_paired_files(inputs)

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        out_dir = inputs.execute_dir
        os.makedirs(out_dir, exist_ok=True)

        from_a = inputs.inputs.get("from_a", [])
        from_b = inputs.inputs.get("from_b", [])
        if isinstance(from_a, (str, Path)):
            from_a = [from_a]
        if isinstance(from_b, (str, Path)):
            from_b = [from_b]

        a_path = Path(from_a[0])
        b_path = Path(from_b[0])
        out_path = Path(out_dir) / f"{a_path.stem}.csv"
        out_path.write_bytes(a_path.read_bytes() + b"\n---\n" + b_path.read_bytes())
        return {
            "records": [
                {"path": str(out_path), "sources": inputs.inputs["source_ids"][0]}
            ]
        }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        return declared_file_result(inputs)


def test_name_grouping_creates_co_input_edges(pipeline_env: dict[str, str]):
    """NAME grouping pairs two independent ingest streams by filename stem.

    Two ``DataGenerator`` steps run with different seeds but identical
    ``count``, so they produce artifacts with **matching** ``original_name``
    values (``dataset_00000.csv``, ``dataset_00001.csv``) and **no shared
    ancestry**. The downstream NAME-paired op must:
      - Produce one output per matched stem (2 total).
      - Materialize co-input edges from BOTH input roles to each output.
      - Record the edges of a pair in one execution, and each pair in its own.

    NAME grouping selects which inputs the operation receives together.
    The operation explicitly declares both parents for each output.
    """
    delta_root = pipeline_env["delta_root"]
    pipeline = create_native_pipeline(
        name="test_name_grouping",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    step_a = pipeline.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    step_b = pipeline.run(
        DataGenerator,
        params={"count": 2, "seed": 99},
    )
    pipeline.run(
        DualInputName,
        inputs={
            "from_a": step_a.output("datasets"),
            "from_b": step_b.output("datasets"),
        },
    )

    result = pipeline.finalize()
    assert result["overall_success"]

    assert count_artifacts_by_step(delta_root, 2) == 2
    assert count_executions_by_step(delta_root, 2) == 2

    output_ids = get_execution_outputs(delta_root, 2, "result")
    assert len(set(output_ids)) == 2, (
        "NAME outputs collided on artifact_id — execute() bytes must depend "
        "on both inputs."
    )

    a_ids = set(get_execution_outputs(delta_root, 0, "datasets"))
    b_ids = set(get_execution_outputs(delta_root, 1, "datasets"))
    assert len(a_ids) == 2
    assert len(b_ids) == 2
    assert not a_ids & b_ids, "Independent ingests must produce distinct IDs"

    edges = load_artifact_edges(delta_root, output_ids)
    assert edges.height == 4, (
        f"Expected 4 incoming edges (2 outputs x 2 sources), got {edges.height}"
    )

    by_output: dict[str, list[dict]] = {}
    for row in edges.iter_rows(named=True):
        by_output.setdefault(row["target_artifact_id"], []).append(row)
    assert len(by_output) == 2

    pair_execution_ids: set[str] = set()
    for tid, in_edges in by_output.items():
        sources = {e["source_artifact_id"] for e in in_edges}
        assert sources & a_ids, f"output {tid} missing from_a edge"
        assert sources & b_ids, f"output {tid} missing from_b edge"

        execution_ids = {e["execution_run_id"] for e in in_edges}
        assert len(execution_ids) == 1, (
            f"Edges for output {tid} must share a single execution ID, got {execution_ids}"
        )
        assert None not in execution_ids, f"output {tid} has a null execution ID"
        pair_execution_ids.update(execution_ids)

    assert len(pair_execution_ids) == 2, (
        f"Each pair must have its own execution, got {pair_execution_ids}"
    )


class TripleInputDiamond(OperationDefinition):
    """Three-input CSV operation for testing k=3 COMMON_ANCESTOR diamonds."""

    name = "triple_input_diamond"
    description = "Combine three CSV inputs from parallel branches"

    class InputRole(StrEnum):
        branch_a = "branch_a"
        branch_b = "branch_b"
        branch_c = "branch_c"

    class OutputRole(StrEnum):
        result = "result"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.branch_a: InputSpec(artifact_type="csv"),
        InputRole.branch_b: InputSpec(artifact_type="csv"),
        InputRole.branch_c: InputSpec(artifact_type="csv"),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["branch_a", "branch_b", "branch_c"]},
        ),
    }
    group_by: GroupByStrategy | None = GroupByStrategy.COMMON_ANCESTOR
    runner_resources: RunnerResources = RunnerResources(time_limit="00:10:00")
    batch_strategy: BatchStrategy = BatchStrategy(job_name="triple_input_diamond")

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return prepare_paired_files(inputs)

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        out_dir = inputs.execute_dir
        os.makedirs(out_dir, exist_ok=True)
        paths = []
        for role in ("branch_a", "branch_b", "branch_c"):
            val = inputs.inputs.get(role, [])
            if isinstance(val, (str, Path)):
                val = [val]
            paths.append(Path(val[0]))
        out_path = (
            Path(out_dir) / f"{paths[0].stem}__{paths[1].stem}__{paths[2].stem}.csv"
        )
        out_path.write_bytes(b"\n---\n".join(p.read_bytes() for p in paths))
        return {
            "records": [
                {"path": str(out_path), "sources": inputs.inputs["source_ids"][0]}
            ]
        }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        return declared_file_result(inputs)


class DiamondPairComposite(CompositeDefinition):
    """Root composite pairing parallel diamond branches via COMMON_ANCESTOR."""

    name = "diamond_pair_composite"
    group_by: GroupByStrategy | None = GroupByStrategy.COMMON_ANCESTOR

    class InputRole(StrEnum):
        primary = "primary"
        secondary = "secondary"

    class OutputRole(StrEnum):
        result = "result"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.primary: InputSpec(artifact_type="csv"),
        InputRole.secondary: InputSpec(artifact_type="csv"),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(artifact_type="csv"),
    }

    def compose(self, ctx: CompositeContext) -> None:
        paired = ctx.call(
            DualInputDataLineage,
            inputs={
                "primary": ctx.input("primary"),
                "secondary": ctx.input("secondary"),
            },
        )
        ctx.output("result", paired.output("result"))


def test_common_ancestor_asymmetric_diamond_with_filters_and_one_to_n(
    pipeline_env: dict[str, str],
) -> None:
    """Asymmetric diamond with independent Filters and 1:N fan-out pairs cleanly."""
    delta_root = pipeline_env["delta_root"]
    pipeline = create_native_pipeline(
        name="test_common_ancestor_diamond",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    # Step 0: 3 source designs
    designs = pipeline.run(DataGenerator, params={"count": 3, "seed": 42})
    # Step 1 (Branch A, depth 1): 1 transform per design -> 3 items
    branch_a = pipeline.run(
        DataTransformer,
        inputs={"dataset": designs.output("datasets")},
        params={"scale_factor": 1.5, "variants": 1, "seed": 100},
    )
    # Step 2 (Branch B, depth 2, 1:2 fan-out): transform -> transform(variants=2) -> 6 items
    branch_b_mid = pipeline.run(
        DataTransformer,
        inputs={"dataset": designs.output("datasets")},
        params={"scale_factor": 2.0, "variants": 1, "seed": 200},
    )
    branch_b = pipeline.run(
        DataTransformer,
        inputs={"dataset": branch_b_mid.output("dataset")},
        params={"scale_factor": 0.5, "variants": 2, "seed": 300},
    )
    # Score both branches and apply independent Filters dropping different designs
    pipeline.run(MetricCalculator, inputs={"dataset": branch_a.output("dataset")})
    pipeline.run(MetricCalculator, inputs={"dataset": branch_b.output("dataset")})

    filtered_a = pipeline.run(
        Filter,
        inputs={"passthrough": branch_a.output("dataset")},
        params={
            "criteria": [
                {"metric": "distribution.max", "operator": "ge", "value": -1e9}
            ]
        },
    )
    filtered_b = pipeline.run(
        Filter,
        inputs={"passthrough": branch_b.output("dataset")},
        params={
            "criteria": [
                {"metric": "distribution.max", "operator": "ge", "value": -1e9}
            ]
        },
    )

    # Reconverge via COMMON_ANCESTOR: 3 x (1:2) = 6 pairs
    joined = pipeline.run(
        DualInputDataLineage,
        inputs={
            "primary": filtered_a.output("passthrough"),
            "secondary": filtered_b.output("passthrough"),
        },
        group_by=GroupByStrategy.COMMON_ANCESTOR,
    )
    # Root composite with group_by=COMMON_ANCESTOR also works at the pipeline boundary
    comp = pipeline.run(
        DiamondPairComposite,
        inputs={
            "primary": filtered_a.output("passthrough"),
            "secondary": filtered_b.output("passthrough"),
        },
    )

    result = pipeline.finalize()
    assert result["overall_success"]
    assert count_artifacts_by_step(delta_root, joined.step_number) == 6
    # Composite runs the same inner op on the same pairs, so content-addressed
    # artifacts deduplicate to step 8 while step 9 accepts all 6 occurrences.
    assert count_executions_by_step(delta_root, comp.step_number) == 6
    joined_outputs = get_execution_outputs(delta_root, joined.step_number, "result")
    comp_outputs = get_execution_outputs(delta_root, comp.step_number, "result")
    assert len(joined_outputs) == 6
    assert set(comp_outputs) == set(joined_outputs)

    # Verify every paired output's primary and secondary share the exact same design ancestor
    design_ids = set(get_execution_outputs(delta_root, 0, "datasets"))
    a_ids = set(get_execution_outputs(delta_root, 1, "dataset"))
    b_ids = set(get_execution_outputs(delta_root, 3, "dataset"))

    a_to_design = {
        row["target_artifact_id"]: row["source_artifact_id"]
        for row in load_artifact_edges(delta_root, list(a_ids)).iter_rows(named=True)
        if row["source_artifact_id"] in design_ids
    }
    mid_ids = set(get_execution_outputs(delta_root, 2, "dataset"))
    mid_to_design = {
        row["target_artifact_id"]: row["source_artifact_id"]
        for row in load_artifact_edges(delta_root, list(mid_ids)).iter_rows(named=True)
        if row["source_artifact_id"] in design_ids
    }
    b_to_design = {
        row["target_artifact_id"]: mid_to_design[row["source_artifact_id"]]
        for row in load_artifact_edges(delta_root, list(b_ids)).iter_rows(named=True)
        if row["source_artifact_id"] in mid_to_design
    }
    by_out: dict[str, dict[str, str]] = {}
    for row in load_artifact_edges(delta_root, joined_outputs).iter_rows(named=True):
        src, tgt = row["source_artifact_id"], row["target_artifact_id"]
        if src in a_ids:
            by_out.setdefault(tgt, {})["a"] = src
        elif src in b_ids:
            by_out.setdefault(tgt, {})["b"] = src
    assert len(by_out) == 6
    for parents in by_out.values():
        assert a_to_design[parents["a"]] == b_to_design[parents["b"]]


def test_common_ancestor_independent_filter_drops_only_pairs_survivors(
    pipeline_env: dict[str, str],
) -> None:
    """Independent Filters dropping different designs under a shared root drop orphans."""
    from artisan.visualization import inspect_metrics

    delta_root = pipeline_env["delta_root"]
    pipeline = create_native_pipeline(
        name="test_common_ancestor_filter_drops",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    # Shared single root -> 3 sibling designs so all branches share a common root
    root = pipeline.run(DataGenerator, params={"count": 1, "seed": 42})
    designs = pipeline.run(
        DataTransformer,
        inputs={"dataset": root.output("datasets")},
        params={"scale_factor": 1.0, "noise_amplitude": 0.5, "variants": 3, "seed": 7},
    )
    scores = pipeline.run(
        MetricCalculator, inputs={"dataset": designs.output("dataset")}
    )
    metrics_df = inspect_metrics(delta_root, step_number=scores.step_number)
    medians = sorted(metrics_df["distribution.median"].to_list())
    assert len(medians) == 3
    assert medians[0] < medians[1] < medians[2]

    # Filter designs differently for each branch: A drops lowest, B drops highest
    kept_for_a = pipeline.run(
        Filter,
        inputs={"passthrough": designs.output("dataset")},
        params={
            "criteria": [
                {
                    "metric": "distribution.median",
                    "operator": "ge",
                    "value": medians[1],
                    "step_number": scores.step_number,
                }
            ]
        },
    )
    kept_for_b = pipeline.run(
        Filter,
        inputs={"passthrough": designs.output("dataset")},
        params={
            "criteria": [
                {
                    "metric": "distribution.median",
                    "operator": "le",
                    "value": medians[1],
                    "step_number": scores.step_number,
                }
            ]
        },
    )
    branch_a = pipeline.run(
        DataTransformer,
        inputs={"dataset": kept_for_a.output("passthrough")},
        params={"scale_factor": 1.5, "variants": 1, "seed": 100},
    )
    branch_b = pipeline.run(
        DataTransformer,
        inputs={"dataset": kept_for_b.output("passthrough")},
        params={"scale_factor": 2.0, "variants": 2, "seed": 200},
    )
    joined = pipeline.run(
        DualInputDataLineage,
        inputs={
            "primary": branch_a.output("dataset"),
            "secondary": branch_b.output("dataset"),
        },
        group_by=GroupByStrategy.COMMON_ANCESTOR,
    )

    result = pipeline.finalize()
    assert result["overall_success"]
    assert len(get_execution_outputs(delta_root, branch_a.step_number, "dataset")) == 2
    assert len(get_execution_outputs(delta_root, branch_b.step_number, "dataset")) == 4
    # Only the middle design survives on both branches -> 1 x 2 = 2 pairs; orphans dropped
    assert count_artifacts_by_step(delta_root, joined.step_number) == 2


def test_common_ancestor_three_way_diamond(pipeline_env: dict[str, str]) -> None:
    """3-way hierarchical diamond pairs cleanly without spurious N:M blowup."""
    delta_root = pipeline_env["delta_root"]
    pipeline = create_native_pipeline(
        name="test_common_ancestor_three_way",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    designs = pipeline.run(DataGenerator, params={"count": 2, "seed": 42})
    branch_a = pipeline.run(
        DataTransformer,
        inputs={"dataset": designs.output("datasets")},
        params={"scale_factor": 1.1, "variants": 1, "seed": 10},
    )
    seqs = pipeline.run(
        DataTransformer,
        inputs={"dataset": designs.output("datasets")},
        params={"scale_factor": 1.2, "variants": 2, "seed": 20},
    )
    branch_b = pipeline.run(
        DataTransformer,
        inputs={"dataset": seqs.output("dataset")},
        params={"scale_factor": 1.3, "variants": 1, "seed": 30},
    )
    branch_c = pipeline.run(
        DataTransformer,
        inputs={"dataset": seqs.output("dataset")},
        params={"scale_factor": 1.4, "variants": 1, "seed": 40},
    )
    joined = pipeline.run(
        TripleInputDiamond,
        inputs={
            "branch_a": branch_a.output("dataset"),
            "branch_b": branch_b.output("dataset"),
            "branch_c": branch_c.output("dataset"),
        },
    )

    result = pipeline.finalize()
    assert result["overall_success"]
    # 2 designs * 2 seqs = 4 hierarchical triples (not 2 * 2 * 2 = 8 N:M)
    assert count_artifacts_by_step(delta_root, joined.step_number) == 4


def test_common_ancestor_rejects_n_to_m_and_directed_inputs_in_pipeline(
    pipeline_env: dict[str, str],
) -> None:
    """Pipeline steps fail loudly on N:M fan-out and directed ancestry under COMMON_ANCESTOR."""
    pipeline = create_native_pipeline(
        name="test_common_ancestor_failures",
        delta_root=pipeline_env["delta_root"],
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    designs = pipeline.run(DataGenerator, params={"count": 1, "seed": 42})
    branch_a = pipeline.run(
        DataTransformer,
        inputs={"dataset": designs.output("datasets")},
        params={"scale_factor": 1.5, "variants": 2, "seed": 100},
    )
    branch_b = pipeline.run(
        DataTransformer,
        inputs={"dataset": designs.output("datasets")},
        params={"scale_factor": 2.0, "variants": 2, "seed": 200},
    )

    nm_step = pipeline.run(
        DualInputDataLineage,
        inputs={
            "primary": branch_a.output("dataset"),
            "secondary": branch_b.output("dataset"),
        },
        group_by=GroupByStrategy.COMMON_ANCESTOR,
    )
    assert nm_step.status == StepStatus.FAILED
    assert "N:M fan-out" in (nm_step.error or "")

    directed_step = pipeline.run(
        DualInputDataLineage,
        inputs={
            "primary": designs.output("datasets"),
            "secondary": branch_a.output("dataset"),
        },
        group_by=GroupByStrategy.COMMON_ANCESTOR,
    )
    assert directed_step.status == StepStatus.FAILED
    assert "GroupByStrategy.ANCESTOR_DESCENDANT" in (directed_step.error or "")

    pipeline.finalize()
