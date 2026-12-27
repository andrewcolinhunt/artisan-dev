"""One history table answers which run and settings produced each output."""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow.parquet as pq
import pytest
from fixtures.failure_ops import FailExecute
from fixtures.history_ops import GenerateBeside, TaggedPassthrough, WaitForFile

from artisan.composites.examples import GenerateAndScore
from artisan.cli import main
from artisan.errors import ArtisanError
from artisan.execution import CalledOperation
from artisan.inspection import inspect_evidence
from artisan.operations.curator import Filter, IngestPipelineStep, Merge
from artisan.operations.examples import (
    DataGenerator,
    DataTransformer,
    MetricCalculator,
)
from artisan.operations.examples.configured_generator import ConfiguredGenerator
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    list_runs,
    run_status,
)
from artisan.orchestration.runners import LocalRunner
from artisan.storage import ArtifactStore
from artisan.visualization import (
    AncestorSpec,
    AnchorSpec,
    project_lineage,
    read_history,
)

from .conftest import create_native_pipeline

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
        gen = alpha.run(
            DataGenerator, params={"count": 2, "seed": 1}, name="generate"
        )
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
            params={"api_token": "sk-test-0123456789abcdefghij"},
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
        history.select("run_name", "step_name", "role", "produced", "reused_from")
        .iter_rows()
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


def test_read_history_keeps_redacted_values_redacted(
    campaign: dict[str, Any],
) -> None:
    history = read_history(campaign["root"], step_name="tagged")
    assert history.height == 2
    assert "0123456789abcdefghij" not in history["params"][0]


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
        .select("artifact_id", "operation", "params", "called_params")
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
    assert first[0]["params"]["rows_per_file"] == 10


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
