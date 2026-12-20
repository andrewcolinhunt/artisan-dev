"""End-to-end integration tests for exact metric tables, batch lineage, and projection."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from artisan.operations.examples import DataGenerator, DataTransformer, MetricCalculator
from artisan.orchestration import StepStatus
from artisan.provenance import (
    AncestorSpec,
    AnchorSpec,
    DescendantSpec,
    project_lineage,
)
from artisan.storage import ArtifactStore, export_publication
from artisan.visualization import (
    OutcomeSelection,
    read_metric_observations,
)

from .conftest import create_native_pipeline

pytestmark = pytest.mark.integration


def test_end_to_end_pipeline_projection_exact_tables_and_publication_parity(
    pipeline_env: dict[str, str],
    tmp_path: Path,
) -> None:
    delta_root = pipeline_env["delta_root"]

    # Run 1: generate -> transform -> metrics
    p1 = create_native_pipeline(
        name="retrieval_run_1",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )
    gen1 = p1.run(
        definition=DataGenerator,
        name="generate",
        params={"count": 3, "seed": 11},
    )
    xfm1 = p1.run(
        definition=DataTransformer,
        name="transform",
        inputs={"dataset": gen1.output("datasets")},
        params={"scale_factor": 2.0, "variants": 2, "seed": 100},
    )
    met1 = p1.run(
        definition=MetricCalculator,
        name="score",
        inputs={"dataset": xfm1.output("dataset")},
    )
    p1.finalize()
    run1_id = p1.config.pipeline_run_id
    assert gen1.status is StepStatus.SUCCEEDED
    assert xfm1.status is StepStatus.SUCCEEDED
    assert met1.status is StepStatus.SUCCEEDED

    # Run 2 in the SAME store with conflicting step names at step 0
    p2 = create_native_pipeline(
        name="retrieval_run_2",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )
    gen2 = p2.run(
        definition=DataGenerator,
        name="alt_generate",
        params={"count": 2, "seed": 22},
    )
    p2.finalize()
    run2_id = p2.config.pipeline_run_id
    assert gen2.status is StepStatus.SUCCEEDED

    store = ArtifactStore(delta_root)

    # 1. Run-scoped membership keeps distinct step names across runs in one store
    mem1 = store.provenance.load_accepted_membership_df(pipeline_run_id=run1_id)
    mem2 = store.provenance.load_accepted_membership_df(pipeline_run_id=run2_id)
    assert set(mem1.filter(pl.col("step_number") == 0)["step_name"].to_list()) == {
        "generate"
    }
    assert set(mem2.filter(pl.col("step_number") == 0)["step_name"].to_list()) == {
        "alt_generate"
    }
    assert mem1.filter(pl.col("step_name") == "transform").height == 6
    assert mem1.filter(pl.col("step_name") == "score").height == 6

    # 2. MetricObservationSet.to_dataframe() preserves exact unrounded metrics
    obs = read_metric_observations(
        delta_root,
        OutcomeSelection(pipeline_run_id=run1_id, step_name="score", role="metrics"),
        [["distribution", "median"], ["summary", "row_count"]],
    )
    wide_obs = obs.to_dataframe()
    assert wide_obs.height == 6
    assert wide_obs.schema["distribution.median"] == pl.Float64
    assert wide_obs.schema["summary.row_count"] == pl.Int64
    tidy_obs = obs.to_dataframe(layout="tidy")
    assert tidy_obs.height == 12

    # 3. project_lineage joins transformed variants back to parent datasets and forward to metrics
    projected = project_lineage(
        store,
        anchor=AnchorSpec(pipeline_run_id=run1_id, step_name="transform"),
        ancestors={
            "source": AncestorSpec(
                step_name="generate",
                include_name=True,
                include_step=True,
            ),
        },
        descendants={
            "score": DescendantSpec(
                step_name="score",
                artifact_type="metric",
            ),
        },
    )
    assert projected.height == 6
    assert projected["source::artifact_id"].n_unique() == 3
    assert projected["source::step_name"].unique().to_list() == ["generate"]
    assert projected["score::distribution.median"].null_count() == 0
    assert projected.schema["score::distribution.median"] == pl.Float64
    assert projected.schema["score::summary.row_count"] == pl.Int64

    # Explicit Polars cross-variant aggregation by parent source
    summary = projected.group_by("source::artifact_id").agg(
        pl.len().alias("n_variants"),
        pl.col("score::distribution.median").mean().alias("mean_median"),
    )
    assert summary.height == 3
    assert summary["n_variants"].to_list() == [2, 2, 2]

    # 4. Exact live vs PublicationExport.open_store() parity
    publication = export_publication(store, tmp_path / "pub", redact=())
    pub_store = publication.open_store()
    assert pub_store.provenance.load_accepted_membership_df(
        pipeline_run_id=run1_id
    ).equals(mem1)
    pub_projected = project_lineage(
        pub_store,
        anchor=AnchorSpec(pipeline_run_id=run1_id, step_name="transform"),
        ancestors={
            "source": AncestorSpec(
                step_name="generate",
                include_name=True,
                include_step=True,
            ),
        },
        descendants={
            "score": DescendantSpec(
                step_name="score",
                artifact_type="metric",
            ),
        },
    )
    assert pub_projected.equals(projected)
