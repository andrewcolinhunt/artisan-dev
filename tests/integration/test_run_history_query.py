"""One history table answers which run and settings produced each output."""

from __future__ import annotations

import json
import logging
import shutil
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow.parquet as pq
import pytest
from fixtures.failure_ops import FailExecute
from fixtures.history_ops import (
    ConstantMetric,
    GenerateBeside,
    TaggedPassthrough,
    TypedPassthrough,
    WaitForFile,
)

from artisan.cli import main
from artisan.composites.examples import GenerateAndScore
from artisan.errors import ArtisanError
from artisan.execution import CalledOperation
from artisan.inspection import inspect_evidence
from artisan.operations.curator import Filter, IngestPipelineStep, Merge
from artisan.operations.curator.filter import Criterion
from artisan.operations.examples import (
    CsvPair,
    DataGenerator,
    DataTransformer,
    MetricCalculator,
    StreamingEcho,
)
from artisan.operations.examples.configured_generator import ConfiguredGenerator
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    list_runs,
    run_status,
)
from artisan.orchestration.runners import LocalRunner
from artisan.schemas.composites.plan import CalledOperationContract, ExecutionRecipe
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage import ArtifactStore
from artisan.storage.io.retained_store import open_configured_store
from artisan.visualization import (
    AncestorSpec,
    AnchorSpec,
    StoreHistories,
    project_lineage,
    read_histories,
    read_history,
)

from .conftest import _SerialNativePipelineRunner, create_native_pipeline

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def campaign(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Three runs over one store with every way a step can end up in history."""
    root = tmp_path_factory.mktemp("campaign")
    env = {
        name: str(root / name)
        for name in ("delta_root", "staging_root", "working_root")
    }
    runs: dict[str, str] = {}
    with create_native_pipeline(name="alpha", **env) as alpha:
        runs["alpha"] = alpha.config.pipeline_run_id
        gen = alpha.run(DataGenerator, params={"count": 2, "seed": 1}, name="generate")
        alpha.run(
            MetricCalculator,
            inputs={"dataset": gen.output("datasets")},
            name="score_raw",
        )
        transformed = alpha.run(
            DataTransformer,
            inputs={"dataset": gen.output("datasets")},
            params={"scale_factor": 2.0, "seed": 3},
            name="transform",
        )
        alpha.run(
            MetricCalculator,
            inputs={"dataset": transformed.output("dataset")},
            name="score_transformed",
        )
        alpha.run(
            Filter,
            inputs={"passthrough": transformed.output("dataset")},
            name="select",
        )
        alpha.run(GenerateAndScore, params={"count": 1, "seed": 7}, name="composite")
        alpha.run(
            TaggedPassthrough,
            inputs={"dataset": gen.output("datasets")},
            params={"label": "first"},
            name="tagged",
        )
        alpha.run(
            GenerateBeside,
            inputs={"given": gen.output("datasets")},
            name="beside",
        )
        assert all(step.status == StepStatus.SUCCEEDED for step in alpha), [
            (step.step_name, step.error) for step in alpha if step.error
        ]
        assert alpha.run(FailExecute, name="broken").status == StepStatus.FAILED
    with create_native_pipeline(name="beta", **env) as beta:
        runs["beta"] = beta.config.pipeline_run_id
        gen = beta.run(DataGenerator, params={"count": 2, "seed": 1}, name="generate")
        extra = beta.run(DataGenerator, params={"count": 1, "seed": 2}, name="extra")
        beta.run(
            Merge,
            inputs=[gen.output("datasets"), extra.output("datasets")],
            name="merged",
        )
        partly = beta.run(
            DataTransformer,
            inputs={"dataset": [gen.output("datasets"), extra.output("datasets")]},
            params={"scale_factor": 2.0, "seed": 3},
            name="transform",
        )
        assert all(step.status == StepStatus.SUCCEEDED for step in beta)
        assert partly.total_count == 3
    with create_native_pipeline(name="gamma", **env) as gamma:
        runs["gamma"] = gamma.config.pipeline_run_id
        again = gamma.run(
            DataGenerator,
            params={"count": 2, "seed": 1},
            name="generate",
            skip_cache=True,
        )
        assert again.status == StepStatus.SUCCEEDED, again.error
    return {"root": env["delta_root"], "env": env, "runs": runs}


def _is_running(pipeline: PipelineManager, *, step_number: int) -> bool:
    status = run_status(pipeline.config.delta_root, pipeline.config.pipeline_run_id)
    return any(
        step.step_number == step_number and step.status == StepStatus.RUNNING
        for step in status.steps
    )


def _step(history: pl.DataFrame, run_name: str, step_name: str) -> pl.DataFrame:
    return history.filter(
        (pl.col("run_name") == run_name) & (pl.col("step_name") == step_name)
    )


def test_read_history_matches_accepted_membership_of_every_run(
    campaign: dict[str, Any],
) -> None:
    history = read_history(campaign["root"])
    membership = ArtifactStore(campaign["root"]).provenance
    keys = ["pipeline_run_id", "step_number", "step_name", "step_run_id", "role"]
    keys += ["artifact_type", "artifact_id"]
    for run_id in campaign["runs"].values():
        expected = membership.load_accepted_membership_df(pipeline_run_id=run_id)
        found = history.filter(pl.col("pipeline_run_id") == run_id)
        assert found.select(keys).sort(keys).equals(expected.select(keys).sort(keys))


def test_read_history_reports_every_output_of_the_campaign(
    campaign: dict[str, Any],
) -> None:
    history = read_history(campaign["root"])
    alpha, beta = campaign["runs"]["alpha"], campaign["runs"]["beta"]

    counts = Counter(
        history.select(
            "run_name", "step_name", "role", "produced", "reused_from"
        ).iter_rows()
    )

    assert counts == {
        ("alpha", "generate", "datasets", True, None): 2,
        ("alpha", "score_raw", "metrics", True, None): 2,
        ("alpha", "transform", "dataset", True, None): 2,
        ("alpha", "score_transformed", "metrics", True, None): 2,
        ("alpha", "select", "passthrough", False, None): 2,
        ("alpha", "composite", "dataset", True, None): 1,
        ("alpha", "composite", "metrics", True, None): 1,
        ("alpha", "tagged", "dataset", False, None): 2,
        ("alpha", "beside", "kept", False, None): 2,
        ("alpha", "beside", "made", True, None): 1,
        ("beta", "generate", "datasets", True, alpha): 2,
        ("beta", "extra", "datasets", True, None): 1,
        ("beta", "merged", "merged", False, None): 3,
        ("beta", "transform", "dataset", True, alpha): 2,
        ("beta", "transform", "dataset", True, None): 1,
        ("gamma", "generate", "datasets", True, None): 2,
    }
    assert history["run_name"].n_unique() == 3
    assert history.filter(pl.col("pipeline_run_id") == beta)["run_name"][0] == "beta"
    step = _step(history, "alpha", "transform")
    assert step["operation"][0] == (
        "artisan.operations.examples.data_transformer.DataTransformer"
    )
    assert json.loads(step["params"][0])["scale_factor"] == 2.0
    assert step["called_params"][0] is None
    assert step["finished_at"].null_count() == 0


def test_read_history_keeps_equal_content_once_per_run(
    campaign: dict[str, Any],
) -> None:
    history = read_history(campaign["root"], step_name="generate")
    per_content = history.group_by("artifact_id").agg(pl.col("run_name").sort())
    assert per_content["run_name"].to_list() == [["alpha", "beta", "gamma"]] * 2


def test_read_history_describes_composite_calls(campaign: dict[str, Any]) -> None:
    history = read_history(campaign["root"], step_name="composite")
    calls = json.loads(history["called_params"][0])

    by_path = {call["path"]: call for call in calls}
    assert by_path["generate"]["params"]["seed"] == 7
    assert by_path["generate"]["operation"].endswith(".DataGenerator")
    assert "transform_and_score" in by_path
    assert any(path.startswith("transform_and_score/") for path in by_path)


def test_read_history_applies_filters(campaign: dict[str, Any]) -> None:
    root, runs = campaign["root"], campaign["runs"]
    full = read_history(root)
    one = full["artifact_id"][0]

    assert set(read_history(root, pipeline_run_id=runs["gamma"])["run_name"]) == {
        "gamma"
    }
    assert set(read_history(root, run_name="beta")["run_name"]) == {"beta"}
    by_class = read_history(root, operation="DataTransformer")
    assert by_class.height == 5
    assert by_class.equals(
        read_history(
            root,
            operation="artisan.operations.examples.data_transformer.DataTransformer",
        )
    )
    assert set(read_history(root, artifact_type="metric")["artifact_type"]) == {
        "metric"
    }
    assert set(read_history(root, artifact_ids=[one])["artifact_id"]) == {one}
    empty = read_history(root, artifact_ids=[])
    assert empty.is_empty()
    assert empty.schema == full.schema
    assert read_history(root, params={"count": 1.0, "seed": 2}).height == 1
    assert read_history(root, params={"seed": True}).is_empty()
    assert read_history(root, operation="DataGenerator", params={"seed": 99}).is_empty()


def test_read_history_rejects_a_parameter_no_matching_step_records(
    campaign: dict[str, Any],
) -> None:
    with pytest.raises(ArtisanError, match="'scale_facter'"):
        read_history(campaign["root"], params={"scale_facter": 2.0})
    with pytest.raises(ArtisanError, match="'scale_factor'"):
        read_history(
            campaign["root"], operation="DataGenerator", params={"scale_factor": 2}
        )


def test_read_history_joins_to_project_lineage(campaign: dict[str, Any]) -> None:
    store = ArtifactStore(campaign["root"])
    top = project_lineage(
        store,
        anchor=AnchorSpec(
            pipeline_run_id=campaign["runs"]["alpha"], step_name="score_transformed"
        ),
        ancestors={"dataset": AncestorSpec(step_name="generate")},
    )
    history = read_history(campaign["root"])

    made = (
        history.filter(pl.col("produced"))
        .select("artifact_id", "operation", "params", "called_params", "other_settings")
        .unique()
    )
    joined = top.join(
        made, left_on="dataset::artifact_id", right_on="artifact_id", how="left"
    )

    assert joined.height == 2
    assert {json.loads(value)["seed"] for value in joined["params"]} == {1}


def test_read_history_reports_an_imported_output_as_produced(
    campaign: dict[str, Any], tmp_path: Path
) -> None:
    env = {
        name: str(tmp_path / name)
        for name in ("delta_root", "staging_root", "working_root")
    }
    with create_native_pipeline(name="destination", **env) as destination:
        imported = destination.run(
            IngestPipelineStep,
            params={
                "source_delta_root": campaign["root"],
                "source_run_id": campaign["runs"]["gamma"],
                "source_step": 0,
            },
            name="imported",
        )
        assert imported.status == StepStatus.SUCCEEDED, imported.error

    history = read_history(env["delta_root"])

    assert history["produced"].to_list() == [True, True]
    assert history["reused_from"].to_list() == [None, None]
    assert history["operation"][0].endswith(".IngestPipelineStep")
    source_ids = set(read_history(campaign["root"])["artifact_id"])
    assert source_ids.isdisjoint(history["artifact_id"])


def test_inspection_pages_the_same_history_rows(campaign: dict[str, Any]) -> None:
    arguments: dict[str, Any] = {"operation": "DataTransformer", "limit": 2}
    rows: list[dict[str, Any]] = []
    while True:
        page = inspect_evidence(
            "query_history", arguments, delta_root=campaign["root"]
        ).model_dump(mode="json")
        rows.extend(page["items"])
        if page["follow_up"] is None:
            break
        arguments = page["follow_up"]["arguments"]

    expected = read_history(campaign["root"], operation="DataTransformer")
    assert [row["artifact_id"] for row in rows] == expected["artifact_id"].to_list()
    assert [row["reused_from"] for row in rows] == expected["reused_from"].to_list()
    assert list(rows[0]) == ["pipeline_run_id", *expected.columns[1:]]


def test_inspection_reports_an_unknown_parameter(campaign: dict[str, Any]) -> None:
    with pytest.raises(ArtisanError, match="'sed'"):
        inspect_evidence(
            "query_history", {"params": {"sed": 1}}, delta_root=campaign["root"]
        )


@pytest.mark.parametrize(
    "extra",
    [
        {"descendants": {"dataset": {}}},
        {"descendants": {"score": {"from_ancestor": "missing"}}},
    ],
)
def test_inspection_rejects_invalid_lineage_aliases(
    campaign: dict[str, Any], extra: dict[str, Any]
) -> None:
    arguments = {"anchor": {}, "ancestors": {"dataset": {}}} | extra
    with pytest.raises(ArtisanError):
        inspect_evidence("project_lineage", arguments, delta_root=campaign["root"])


def test_inspection_projects_lineage(campaign: dict[str, Any]) -> None:
    arguments: dict[str, Any] = {
        "anchor": {
            "pipeline_run_id": campaign["runs"]["alpha"],
            "step_name": "score_transformed",
        },
        "ancestors": {"dataset": {"step_name": "generate"}},
        "limit": 1,
    }

    first = inspect_evidence(
        "project_lineage", arguments, delta_root=campaign["root"]
    ).model_dump(mode="json")
    second = inspect_evidence(
        "project_lineage",
        first["follow_up"]["arguments"],
        delta_root=campaign["root"],
    ).model_dump(mode="json")

    assert first["total_items"] == 2
    ids = {page["items"][0]["dataset::artifact_id"] for page in (first, second)}
    assert len(ids) == 2


def test_cli_queries_history_from_a_request_file(
    campaign: dict[str, Any], tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    request = tmp_path / "request.json"
    request.write_text(json.dumps({"run_name": "gamma"}))

    status = main(
        [
            "inspect",
            "run",
            "query_history",
            "--delta-root",
            campaign["root"],
            "--request",
            str(request),
        ]
    )

    assert status == 0
    assert json.loads(capfd.readouterr().out)["total_items"] == 2


def test_read_history_separates_configured_calls_with_equal_parameters(
    pipeline_env: dict[str, str],
) -> None:
    runner = LocalRunner()
    selections = [
        {"generator": CalledOperation(DataGenerator, {"count": count})}
        for count in (1, 2)
    ]
    runner.prepare(ConfiguredGenerator, called_operations=selections[0])
    with PipelineManager.create(
        "configured", default_step_runner=runner, **pipeline_env
    ) as pipeline:
        for called in selections:
            result = pipeline.run(ConfiguredGenerator, called_operations=called)
            assert result.status == StepStatus.SUCCEEDED, result.error

    history = read_history(pipeline_env["delta_root"])

    assert history["params"].n_unique() == 1
    first, second = (
        json.loads(history.filter(pl.col("step_number") == n)["called_params"][0])
        for n in (0, 1)
    )
    assert first[0]["path"] == "generator"
    assert [first[0]["params"]["count"], second[0]["params"]["count"]] == [1, 2]
    assert first[0]["params"] == {"count": 1}
    assert history["other_settings"].n_unique() == 1
    recorded = json.loads(history["other_settings"][0])
    assert set(recorded) == set(ExecutionRecipe.model_fields) - {"params_json"}
    assert set(recorded["called_operations"][0]) == set(
        CalledOperationContract.model_fields
    ) - {"fixed_params_json"}


def test_read_history_shows_settings_that_parameters_leave_out(
    pipeline_env: dict[str, str], tmp_path: Path
) -> None:
    scripts = [tmp_path / "one.sh", tmp_path / "two.sh"]
    for index, script in enumerate(scripts):
        script.write_text(f'printf "lines\\nv{index}\\n" > m.csv\n')
    with create_native_pipeline(name="settings", **pipeline_env) as pipeline:
        gen = pipeline.run(DataGenerator, params={"count": 2, "seed": 1})
        for script in scripts:
            pipeline.run(
                StreamingEcho,
                params={"seconds": 1},
                tool={"interpreter": "bash", "executable": str(script)},
                name="tool",
            )
        for strategy in (GroupByStrategy.ZIP, GroupByStrategy.CROSS_PRODUCT):
            pipeline.run(
                CsvPair,
                inputs={role: gen.output("datasets") for role in CsvPair.inputs},
                group_by=strategy,
                name="pair",
            )
        pipeline.run(Merge, inputs=[gen.output("datasets")], name="merge")
        pipeline.run(
            Filter, inputs={"passthrough": gen.output("datasets")}, name="filter"
        )
        assert all(step.status == StepStatus.SUCCEEDED for step in pipeline), [
            step.error for step in pipeline
        ]

    history = read_history(pipeline_env["delta_root"])

    for name in ("tool", "pair"):
        step = history.filter(pl.col("step_name") == name)
        assert step["params"].n_unique() == 1
        assert step["other_settings"].n_unique() == 2
    for name in ("merge", "filter"):
        step = history.filter(pl.col("step_name") == name)
        settings = json.loads(step["other_settings"][0])
        assert set(settings) == set(ExecutionRecipe.model_fields) - {"params_json"}


def test_read_history_converts_wanted_values_to_their_recorded_form(
    pipeline_env: dict[str, str], tmp_path: Path
) -> None:
    criterion = Criterion(metric="x", operator="gt", value=0)
    with create_native_pipeline(name="values", **pipeline_env) as pipeline:
        gen = pipeline.run(DataGenerator, params={"seed": 1})
        pipeline.run(
            TypedPassthrough,
            inputs={"dataset": gen.output("datasets")},
            params={
                "pairing": GroupByStrategy.ZIP,
                "criteria": [criterion],
                "source": tmp_path,
            },
        )

    for wanted in (
        {"pairing": GroupByStrategy.ZIP},
        {"criteria": [criterion]},
        {"source": tmp_path},
    ):
        found = read_history(pipeline_env["delta_root"], params=wanted)
        assert found.height == 1, wanted
    partial = {"criteria": [{"metric": "x", "operator": "gt", "value": 0}]}
    assert read_history(pipeline_env["delta_root"], params=partial).is_empty()


def test_read_history_shows_only_the_latest_attempt_at_a_position(
    pipeline_env: dict[str, str],
) -> None:
    with create_native_pipeline(name="retried", **pipeline_env) as pipeline:
        run_id = pipeline.config.pipeline_run_id
        pipeline.run(DataGenerator, params={"seed": 1})

    def resume() -> PipelineManager:
        committer = open_configured_store(pipeline_env["delta_root"])
        return PipelineManager.resume(
            pipeline_env["delta_root"],
            pipeline_env["staging_root"],
            pipeline_run_id=run_id,
            working_root=pipeline_env["working_root"],
            default_step_runner=_SerialNativePipelineRunner(committer),
        )

    # Two managers opened together give their next step the same position.
    with resume() as earlier, resume() as later:
        first = earlier.run(DataGenerator, params={"seed": 2}, name="first")
        second = later.run(DataGenerator, params={"seed": 3}, name="second")
    assert first.step_number == second.step_number == 1

    history = read_history(pipeline_env["delta_root"])

    assert history.sort("step_number")["step_name"].to_list() == [
        "data_generator",
        "second",
    ]


def test_read_history_reports_shared_content_as_this_runs_own_work(
    pipeline_env: dict[str, str],
) -> None:
    def run(name: str, seeds: list[int]) -> StepResult:
        with create_native_pipeline(name=name, **pipeline_env) as pipeline:
            sources = [
                pipeline.run(DataGenerator, params={"seed": seed}).output("datasets")
                for seed in seeds
            ]
            return pipeline.run(
                ConstantMetric, inputs={"dataset": sources}, name="constant"
            )

    run("old", [1])
    result = run("new", [1, 2])
    status = run_status(
        pipeline_env["delta_root"],
        read_history(pipeline_env["delta_root"], run_name="new")["pipeline_run_id"][0],
    )
    assert result.total_count == 2
    assert status.steps[-1].reused_units == 1

    rows = read_history(
        pipeline_env["delta_root"], run_name="new", step_name="constant"
    )

    assert rows.select("produced", "reused_from").rows() == [(True, None)]


def test_read_history_leaves_out_a_running_step(
    pipeline_env: dict[str, str], tmp_path: Path
) -> None:
    release = tmp_path / "release"
    with create_native_pipeline(name="running", **pipeline_env) as pipeline:
        pipeline.run(DataGenerator, params={"seed": 1})
        waiting = pipeline.submit(WaitForFile, params={"release": str(release)})
        try:
            deadline = time.monotonic() + 60
            while not _is_running(pipeline, step_number=1):
                assert time.monotonic() < deadline
                time.sleep(0.1)
            during = read_history(pipeline_env["delta_root"])
        finally:
            release.touch()
        assert waiting.result().status == StepStatus.SUCCEEDED

    assert during["step_number"].to_list() == [0]
    assert read_history(pipeline_env["delta_root"]).height == 2


def test_read_history_parquet_opens_do_not_grow_with_runs_times_steps(
    pipeline_env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Beyond the store proof that ``list_runs`` pays, opens stay linear."""
    opened: Counter[str] = Counter()
    original = pq.ParquetFile.__init__

    def counting(self: pq.ParquetFile, *args: Any, **kwargs: Any) -> None:
        opened["total"] += 1
        original(self, *args, **kwargs)

    def opens(reader: Callable[[str], object]) -> int:
        opened.clear()
        with monkeypatch.context() as patch:
            patch.setattr(pq.ParquetFile, "__init__", counting)
            reader(pipeline_env["delta_root"])
        return opened["total"]

    def add_runs(count: int) -> None:
        for _ in range(count):
            with create_native_pipeline(name="repeat", **pipeline_env) as pipeline:
                gen = pipeline.run(DataGenerator, params={"seed": 1})
                pipeline.run(Merge, inputs=[gen.output("datasets")])
                pipeline.run(
                    DataTransformer,
                    inputs={"dataset": gen.output("datasets")},
                    params={"seed": 1},
                )

    add_runs(2)
    few = opens(read_history) - opens(list_runs)
    add_runs(4)
    many = opens(read_history) - opens(list_runs)

    assert 0 < many <= 3.5 * few, (few, many)


@pytest.fixture(scope="module")
def multi_stores(
    tmp_path_factory: pytest.TempPathFactory, campaign: dict[str, Any]
) -> dict[str, str]:
    """Three distinct stores for multi-store history queries."""
    root = tmp_path_factory.mktemp("multi_stores")

    gen_env = {
        name: str(root / "gen_only" / name)
        for name in ("delta_root", "staging_root", "working_root")
    }
    with create_native_pipeline(name="gen_only_run", **gen_env) as pipeline:
        gen = pipeline.run(DataGenerator, params={"count": 2, "seed": 1}, name="gen")
        assert gen.status == StepStatus.SUCCEEDED, gen.error

    scaled_root = root / "scaled"
    scaled_env = {
        "delta_root": str(scaled_root / "delta"),
        "staging_root": str(scaled_root / "staging"),
        "files_root": str(scaled_root / "files"),
        "working_root": str(scaled_root / "work"),
    }
    with create_native_pipeline(name="scaled_run", **scaled_env) as pipeline:
        gen = pipeline.run(DataGenerator, params={"count": 1, "seed": 10}, name="gen")
        transformed = pipeline.run(
            DataTransformer,
            inputs={"dataset": gen.output("datasets")},
            params={"scale_factor": 3.5, "seed": 11},
            name="scale",
        )
        scored = pipeline.run(
            MetricCalculator,
            inputs={"dataset": transformed.output("dataset")},
            name="score",
        )
        assert all(step.status == StepStatus.SUCCEEDED for step in pipeline), [
            (step.step_name, step.error) for step in pipeline if step.error
        ]
        assert scored.status == StepStatus.SUCCEEDED

    return {
        "full": campaign["root"],
        "gen_only": gen_env["delta_root"],
        "scaled": scaled_env["delta_root"],
        "scaled_files": scaled_env["files_root"],
    }


def test_read_histories_matches_three_separate_read_history_calls(
    multi_stores: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    ordered = [multi_stores["full"], multi_stores["gen_only"], multi_stores["scaled"]]
    singles = {store: read_history(store) for store in ordered}

    with caplog.at_level(logging.WARNING, logger="artisan.visualization.history"):
        combined = read_histories(ordered)

    assert isinstance(combined, StoreHistories)
    assert combined.unreadable.is_empty()
    assert combined.unreadable.schema == {
        "store": pl.String,
        "error_type": pl.String,
        "message": pl.String,
    }
    assert combined.rows.schema == {
        "store": pl.String,
        **singles[ordered[0]].schema,
    }
    assert combined.rows["store"].unique(maintain_order=True).to_list() == ordered
    for store, single in singles.items():
        subset = combined.rows.filter(pl.col("store") == store).drop("store")
        assert subset.equals(single)

    # Reversing input store order reverses store order in rows.
    reversed_order = list(reversed(ordered))
    reversed_result = read_histories(reversed_order)
    assert (
        reversed_result.rows["store"].unique(maintain_order=True).to_list()
        == reversed_order
    )

    # Equal content in two stores produces rows in both stores.
    shared_ids = set(singles[multi_stores["gen_only"]]["artifact_id"])
    shared_rows = combined.rows.filter(
        pl.col("artifact_id").is_in(list(shared_ids)) & (pl.col("role") == "datasets")
    )
    assert set(shared_rows["store"]) == {
        multi_stores["full"],
        multi_stores["gen_only"],
    }

    # Filters combine identically to single-store calls, including generator artifact_ids.
    target_id = singles[multi_stores["scaled"]]["artifact_id"][0]
    filtered = read_histories(ordered, artifact_ids=(aid for aid in [target_id]))
    assert filtered.rows["store"].to_list() == [multi_stores["scaled"]]
    assert filtered.rows["artifact_id"].to_list() == [target_id]
    assert not caplog.records


def test_read_histories_deduplicates_stores_and_preserves_empty_schemas(
    multi_stores: dict[str, str], tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    full = multi_stores["full"]
    gen_only = multi_stores["gen_only"]
    deduped = read_histories([Path(full), full, gen_only, Path(full)])
    baseline = read_histories([full, gen_only])
    assert deduped.rows.equals(baseline.rows)
    assert deduped.unreadable.equals(baseline.unreadable)

    empty = read_histories([])
    assert empty.rows.is_empty()
    assert empty.rows.schema == baseline.rows.schema
    assert len(empty.rows.columns) == 16
    assert empty.unreadable.is_empty()
    assert empty.unreadable.schema == {
        "store": pl.String,
        "error_type": pl.String,
        "message": pl.String,
    }

    missing_a = str(tmp_path / "missing_a")
    missing_b = str(tmp_path / "missing_b")
    with caplog.at_level(logging.WARNING, logger="artisan.visualization.history"):
        all_bad = read_histories([missing_a, missing_b, Path(missing_a)])

    assert all_bad.rows.is_empty()
    assert all_bad.rows.schema == baseline.rows.schema
    assert all_bad.unreadable["store"].to_list() == [missing_a, missing_b]
    assert all_bad.unreadable["error_type"].to_list() == [
        "IncompatibleStoreError",
        "IncompatibleStoreError",
    ]
    assert len(caplog.records) == 1


def test_read_histories_reports_all_damage_modes_alongside_healthy_stores(
    multi_stores: dict[str, str], tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    source_delta = Path(multi_stores["scaled"])

    def make_damaged(name: str, mutate: Callable[[Path], None]) -> str:
        copy = tmp_path / name / "delta"
        shutil.copytree(source_delta, copy)
        mutate(copy)
        return str(copy)

    def first_match(root: Path, pattern: str) -> Path:
        matches = sorted(root.glob(pattern))
        assert matches, f"No files matched {pattern} under {root}"
        return matches[0]

    steps_logs = sorted(
        (source_delta / "orchestration/steps/_delta_log").glob("*.json")
    )
    assert len(steps_logs) >= 3, "Need at least 3 commits to test a middle log file"

    damaged: list[tuple[str, str]] = [
        (
            make_damaged(
                "wrong_version",
                lambda d: (d / "_artisan/store.json").write_text(
                    '{"format":"artisan.store","version":2}', encoding="utf-8"
                ),
            ),
            "IncompatibleStoreError",
        ),
        (str(tmp_path / "nonexistent/delta"), "IncompatibleStoreError"),
        (
            make_damaged(
                "missing_first_log",
                lambda d: (
                    d / "orchestration/steps/_delta_log/00000000000000000000.json"
                ).unlink(),
            ),
            "StoreIntegrityError",
        ),
        (
            make_damaged(
                "missing_middle_log",
                lambda d: (
                    d / "orchestration/steps/_delta_log/00000000000000000001.json"
                ).unlink(),
            ),
            "DeltaError",
        ),
        (
            make_damaged(
                "corrupt_log",
                lambda d: (
                    d / "orchestration/steps/_delta_log/00000000000000000001.json"
                ).write_text("{not valid json", encoding="utf-8"),
            ),
            "DeltaError",
        ),
        (
            make_damaged(
                "missing_steps_parquet",
                lambda d: first_match(d, "orchestration/steps/**/*.parquet").unlink(),
            ),
            "StoreIntegrityError",
        ),
        (
            make_damaged(
                "missing_memberships_parquet",
                lambda d: first_match(
                    d, "provenance/retained_memberships/**/*.parquet"
                ).unlink(),
            ),
            "StoreIntegrityError",
        ),
        (
            make_damaged(
                "corrupt_step_plan",
                lambda d: first_match(
                    d, "_artisan/step-results/*/plan.json"
                ).write_bytes(b"{corrupt"),
            ),
            "StoreIntegrityError",
        ),
        (
            make_damaged(
                "corrupt_retained_plan",
                lambda d: first_match(
                    d, "_artisan/retained-commits/*/plan.json"
                ).write_bytes(b"{corrupt"),
            ),
            "StoreIntegrityError",
        ),
    ]

    healthy_a = multi_stores["gen_only"]
    healthy_b = multi_stores["scaled"]
    query_stores = [healthy_a, *(path for path, _ in damaged), healthy_b]

    with caplog.at_level(logging.WARNING, logger="artisan.visualization.history"):
        result = read_histories(query_stores)

    assert result.rows["store"].unique(maintain_order=True).to_list() == [
        healthy_a,
        healthy_b,
    ]
    assert (
        result.rows.filter(pl.col("store") == healthy_a)
        .drop("store")
        .equals(read_history(healthy_a))
    )
    assert (
        result.rows.filter(pl.col("store") == healthy_b)
        .drop("store")
        .equals(read_history(healthy_b))
    )
    assert result.unreadable["store"].to_list() == [path for path, _ in damaged]
    assert result.unreadable["error_type"].to_list() == [
        err_type for _, err_type in damaged
    ]
    assert all(result.unreadable["message"].to_list())
    assert len(caplog.records) == 1
    assert f"{len(damaged)} of {len(query_stores)}" in caplog.records[0].getMessage()


def test_read_histories_handles_params_across_stores(
    multi_stores: dict[str, str], tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    gen_only = multi_stores["gen_only"]
    scaled = multi_stores["scaled"]
    missing = str(tmp_path / "missing_store")

    # Parameter recorded by only some stores returns rows from those stores.
    with caplog.at_level(logging.WARNING, logger="artisan.visualization.history"):
        partial = read_histories([gen_only, scaled], params={"scale_factor": 3.5})
    assert partial.unreadable.is_empty()
    assert partial.rows["store"].unique().to_list() == [scaled]
    assert partial.rows.drop("store").equals(
        read_history(scaled, params={"scale_factor": 3.5})
    )
    assert not caplog.records

    # Misspelled parameter raises ArtisanError when readable stores exist, with no warning.
    with (
        caplog.at_level(logging.WARNING, logger="artisan.visualization.history"),
        pytest.raises(ArtisanError, match="'scale_facter'") as caught,
    ):
        read_histories([missing, gen_only, scaled], params={"scale_facter": 3.5})
    assert "scale_factor" in caught.value.envelope.suggestions
    assert not caplog.records

    # With 0 readable stores, unknown params do not raise.
    empty_res = read_histories([], params={"scale_facter": 3.5})
    assert empty_res.rows.is_empty()
    assert empty_res.unreadable.is_empty()

    with caplog.at_level(logging.WARNING, logger="artisan.visualization.history"):
        bad_res = read_histories([missing], params={"scale_facter": 3.5})
    assert bad_res.rows.is_empty()
    assert bad_res.unreadable["store"].to_list() == [missing]
    assert len(caplog.records) == 1


def test_read_histories_rejects_query_errors_and_applies_files_root(
    multi_stores: dict[str, str], tmp_path: Path
) -> None:
    scaled = multi_stores["scaled"]
    with pytest.raises(TypeError):
        read_histories(scaled)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        read_history(scaled, artifact_ids="a" * 32)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        read_histories([scaled], artifact_ids="a" * 32)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Remote"):
        read_histories([], storage=StorageConfig(protocol="s3"))
    with pytest.raises(ValueError, match="Remote"):
        read_histories([scaled, "s3://bucket/delta"])
    with pytest.raises(ValueError, match="nonempty"):
        read_histories([scaled], files_root="")

    # Explicit files_root applies to every store; omitting it uses each store's sibling files.
    default_files = read_histories([scaled])
    explicit_files = read_histories([scaled], files_root=multi_stores["scaled_files"])
    other_files = read_histories([scaled], files_root=str(tmp_path / "alt_files"))
    assert default_files.rows.equals(explicit_files.rows)
    assert default_files.rows.equals(other_files.rows)
