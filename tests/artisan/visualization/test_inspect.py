"""Public inspection selects exact retained metadata and optional observations."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest
from fixtures.candidate_outputs import (
    lookup_prepared_step_hit,
    prepare_scientific,
    publish_prepared_step,
    reuse_prepared_step,
)
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_cache_isolation_store import build_cache_isolation_store
from fixtures.retained_inspection import (
    commit_inspection_attempt,
    commit_observed_execution,
    inspection_store,
)
from fixtures.retained_results import retained_case
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import (
    ApplicationRegistrationError,
    ArtisanError,
)
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas import (
    ArrayArtifact,
    ArrayAxis,
    ArtifactTypes,
    CSVArtifact,
    FileRefArtifact,
    MetricArtifact,
)
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import CachePolicy
from artisan.schemas.execution.assignment import DeliveryIdentity
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.io.publication import publish_immutable_bytes
from artisan.storage.io.retained_store import open_configured_store
from artisan.storage.io.step_infrastructure_error import (
    publish_step_infrastructure_error,
)
from artisan.utils.hashing import compute_content_digest
from artisan.utils.log_paths import worker_log_path
from artisan.visualization.inspect import (
    _build_details,
    _short_error,
    inspect_arrays,
    inspect_commands,
    inspect_csv,
    inspect_failures,
    inspect_metrics,
    inspect_pipeline,
    inspect_step,
    inspect_worker_log,
)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    root = tmp_path / "delta"
    inspection_store(root)
    return root


@pytest.fixture(scope="module")
def empty_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("inspect-empty") / "delta"
    inspection_store(root)
    return root


@pytest.fixture(scope="module")
def committed_attempt_root(
    tmp_path_factory: pytest.TempPathFactory,
) -> tuple[Path, str]:
    root = tmp_path_factory.mktemp("inspect-attempt") / "delta"
    attempt, _ = commit_inspection_attempt(root)
    return root, attempt


def _data(value: int, *, step: int = 0, name: str = "data.csv") -> CSVArtifact:
    return CSVArtifact.draft(f"value\n{value}\n".encode(), name, step).finalize()


def _metric(
    values: dict[str, object], *, step: int = 0, name: str = "metric.json"
) -> MetricArtifact:
    return MetricArtifact.draft(values, name, step).finalize()


def test_public_failures_preserve_whole_partial_reuse_and_global_original_identity(
    root: Path, tmp_path: Path
) -> None:
    committer = inspection_store(root)
    case = retained_case(tmp_path, kind="alias")
    source, admission, receipts = prepare_scientific(committer, case, count=3)
    commit_receipt(committer, receipts[0])
    failed = DeliveryIdentity.new(admission.assignments[1].attempt)
    publish_prepared_step(
        source,
        admission,
        failures={
            1: StepUnitFailure(error="scientific failure", failed_delivery=failed),
            2: StepUnitFailure(error="infrastructure without a delivery"),
        },
    )
    original = inspect_failures(root, pipeline_run_id="synthetic-pipeline")
    source_overview = inspect_pipeline(root, pipeline_run_id="synthetic-pipeline")
    current, selected, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=3
    )
    hit = lookup_prepared_step_hit(current, selected, CachePolicy.STEP_COMPLETED)
    assert hit is not None
    reuse_prepared_step(current, selected, hit)
    assert inspect_failures(root, pipeline_run_id="synthetic-pipeline").equals(original)
    assert inspect_failures(root).equals(original)
    execution, unit = original.sort("scope").to_dicts()
    assert execution["scope"] == "execution"
    assert execution["execution_run_id"] == failed.delivery_id
    assert execution["timestamp_start"] is execution["log"] is None
    assert execution["units"] is None
    assert unit["scope"] == "unit"
    assert unit["units"] == "2"
    assert unit["error"] == "infrastructure without a delivery"
    assert unit["execution_run_id"] is unit["log"] is None
    assert unit["timestamp_start"] is not None
    assert inspect_pipeline(root, pipeline_run_id="synthetic-pipeline")["error"].equals(
        source_overview["error"]
    )


@pytest.mark.parametrize(
    "status",
    ["succeeded", "partial", "pending", "running", "failed", "cancelled", "skipped"],
)
def test_inspection_distinguishes_current_history_and_origin(
    root: Path, status: str
) -> None:
    old, _ = commit_inspection_attempt(
        root, outputs={"output": [_data(1), _metric({"value": 1})]}
    )
    usable = status in {"succeeded", "partial"}
    current, _ = commit_inspection_attempt(
        root,
        status=status,
        outputs={"output": [_data(2), _metric({"value": 2})] if usable else []},
    )
    assert inspect_step(root, 0, step_run_id=old).height == 2
    assert inspect_metrics(root, step_run_id=old)["value"].to_list() == [1]
    assert inspect_csv(root, step_run_id=old)["value"].to_list() == [1]
    selected = inspect_step(root, 0, pipeline_run_id="source-run")
    assert selected.height == (2 if usable else 0)
    assert selected.sort("artifact_type").equals(
        inspect_step(root, 0, step_run_id=current).sort("artifact_type")
    )
    metrics = inspect_metrics(root, pipeline_run_id="source-run")
    assert metrics.height == int(usable)
    if usable:
        assert metrics["value"].to_list() == [2]
    if usable:
        assert inspect_csv(root, pipeline_run_id="source-run")["value"].to_list() == [2]
    else:
        with pytest.raises(ValueError, match="No matching"):
            inspect_csv(root, pipeline_run_id="source-run")
    assert inspect_step(root, 0).height == (4 if usable else 2)
    assert sorted(inspect_csv(root)["value"].to_list()) == ([1, 2] if usable else [1])


@pytest.mark.parametrize(
    "reader", [inspect_step, inspect_metrics, inspect_csv, inspect_arrays]
)
@pytest.mark.parametrize("selection", ["unknown", "wrong_run", "wrong_step"])
def test_inspection_rejects_inconsistent_explicit_attempt(
    committed_attempt_root: tuple[Path, str], reader, selection: str
) -> None:
    root, attempt = committed_attempt_root
    kwargs = {"step_number": 0, "step_run_id": attempt}
    if selection == "unknown":
        kwargs["step_run_id"] = "a" * 32
    elif selection == "wrong_run":
        kwargs["pipeline_run_id"] = "other"
    else:
        kwargs["step_number"] = 1
    with pytest.raises(ValueError, match="attempt"):
        reader(root, **kwargs)


def test_inspect_pipeline_basic_and_distinct_role_counts(root: Path) -> None:
    data = [_data(value, name=f"data-{value}.csv") for value in range(3)]
    commit_inspection_attempt(
        root, name="data_generator", outputs={"data": data, "same": [data[0], data[0]]}
    )
    commit_inspection_attempt(
        root,
        number=1,
        name="metric_calculator",
        outputs={
            "metrics": [
                _metric({"score": value}, step=1, name=f"m-{value}.json")
                for value in range(3)
            ]
        },
    )
    result = inspect_pipeline(root)
    assert result.columns == [
        "step",
        "operation",
        "status",
        "progress",
        "produced",
        "duration",
        "error",
    ]
    assert result["produced"].to_list() == ["3 csv", "3 metric"]
    assert result["operation"].to_list() == ["data_generator", "metric_calculator"]


def test_inspect_saved_artifact_without_an_origin(root: Path) -> None:
    from artisan.visualization import inspect_membership

    artifact = CSVArtifact.draft(b"value\n1\n", "data.csv").finalize()
    commit_inspection_attempt(root, number=4, outputs={"data": [artifact]})

    assert inspect_step(root, 4, pipeline_run_id="source-run")["step"].to_list() == [4]
    members = inspect_membership(root, pipeline_run_id="source-run")
    assert members.select(
        "artifact_id",
        "artifact_type",
        "origin_step_number",
        "step_number",
        "pipeline_run_id",
    ).to_dicts() == [
        {
            "artifact_id": artifact.artifact_id,
            "artifact_type": "csv",
            "origin_step_number": None,
            "step_number": 4,
            "pipeline_run_id": "source-run",
        }
    ]


@pytest.mark.parametrize(
    "status",
    ["succeeded", "partial", "pending", "running", "failed", "cancelled", "skipped"],
)
def test_inspect_pipeline_preserves_authoritative_status(
    root: Path, status: str
) -> None:
    commit_inspection_attempt(root, name="filter", status=status)
    row = inspect_pipeline(root).row(0, named=True)
    assert row["status"] == status
    assert row["produced"] == "-"
    if status in {"succeeded", "partial", "failed", "cancelled"}:
        assert row["duration"] == "1.0s"
    elif status in {"pending", "running"}:
        assert row["duration"].endswith("s")
    else:
        assert row["duration"] == "-"


def test_initialized_empty_inspection_has_typed_empty_results(
    empty_root: Path,
) -> None:
    assert inspect_pipeline(empty_root).is_empty()
    assert inspect_failures(empty_root).is_empty()
    assert inspect_step(empty_root, 0).is_empty()
    assert inspect_metrics(empty_root).is_empty()
    with pytest.raises(ValueError, match="No matching"):
        inspect_csv(empty_root)


def test_inspect_failures_structured_and_plain_records(root: Path) -> None:
    envelope = ArtisanError(
        "op_execute_failed",
        "boom",
        error_type="compute",
        field="params.scale",
        suggestions=["scale_factor"],
    ).to_dict()
    structured = commit_observed_execution(
        root, number=1, error="boom traceback", envelope=envelope
    )
    plain = commit_observed_execution(root, number=2, error="ValueError: bad")
    commit_observed_execution(root, number=3, success=True)
    result = inspect_failures(root)
    assert "recovery_hint" not in result.columns
    assert result.height == 2
    row = result.filter(pl.col("execution_run_id") == structured).row(0, named=True)
    assert (
        row["step"],
        row["code"],
        row["field"],
        row["suggestions"],
        row["error"],
    ) == (
        1,
        "op_execute_failed",
        "params.scale",
        ["scale_factor"],
        "boom traceback",
    )
    assert row["log"].endswith(f"_{structured}.log")
    row = result.filter(pl.col("execution_run_id") == plain).row(0, named=True)
    assert all(row[key] is None for key in ("code", "field", "suggestions"))
    assert row["error"] == "ValueError: bad"


def test_failure_history_excludes_diagnostics_and_current_retry_masks_prior(
    root: Path,
) -> None:
    _, original = commit_inspection_attempt(
        root, status="failed", error="original failure"
    )
    commit_inspection_attempt(root, status="pending")
    commit_inspection_attempt(
        root, run_id="diagnostic", status="failed", replay_of="a" * 32
    )
    assert inspect_failures(root, pipeline_run_id="source-run").is_empty()
    rows = inspect_failures(root)
    assert rows["execution_run_id"].to_list() == [original]
    assert rows["timestamp_start"].to_list() == [None]
    assert rows["log"].to_list() == [None]


def test_failure_without_an_execution_reports_its_units(root: Path) -> None:
    commit_inspection_attempt(
        root, status="failed", failed_delivery=False, error="worker exited"
    )
    row = inspect_failures(root).row(0, named=True)
    assert inspect_failures(root).height == 1
    assert row["scope"] == "unit"
    assert row["units"] == "0"
    assert row["error"] == "worker exited"
    assert row["execution_run_id"] is row["log"] is row["code"] is None


def test_step_failure_before_its_units_reports_the_step(root: Path) -> None:
    tracker = RetainedStepTracker(inspection_store(root), "run")
    record = StepStartRecord(
        step_run_id="a" * 32,
        step_number=3,
        step_name="prepare",
        operation_class="synthetic.Prepare",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]",
        output_types_json="{}",
    )
    tracker.create_attempt(record)
    tracker.transition(record.step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    tracker.transition(
        record.step_run_id,
        StepStatus.RUNNING,
        StepStatus.FAILED,
        result=StepResult(
            step_run_id=record.step_run_id,
            step_number=3,
            step_name="prepare",
            status=StepStatus.FAILED,
            error="Invalid raw inputs: missing.csv",
        ),
    )
    row = inspect_failures(root, pipeline_run_id="run").row(0, named=True)
    assert (row["step"], row["operation"], row["scope"]) == (3, "prepare", "step")
    assert row["error"] == "Invalid raw inputs: missing.csv"
    assert row["units"] is row["execution_run_id"] is row["log"] is None
    assert row["timestamp_start"] is not None


@pytest.mark.parametrize(
    ("infrastructure_error", "step_errors"),
    [("worker exited", []), ("cleanup failed", ["cleanup failed"])],
)
def test_units_sharing_an_error_share_a_row_and_no_failure_repeats(
    root: Path, tmp_path: Path, infrastructure_error: str, step_errors: list[str]
) -> None:
    committer = inspection_store(root)
    results, admission, _ = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias"), count=6
    )
    failed = DeliveryIdentity.new(admission.assignments[3].attempt)
    publish_step_infrastructure_error(
        admission.step_run_id,
        infrastructure_error,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    publish_prepared_step(
        results,
        admission,
        failures={
            **{index: StepUnitFailure(error="worker exited") for index in (0, 1, 2, 5)},
            3: StepUnitFailure(error="bad value", failed_delivery=failed),
            4: StepUnitFailure(error="not dispatched"),
        },
        infrastructure_error=infrastructure_error,
    )
    rows = inspect_failures(root, pipeline_run_id="synthetic-pipeline").to_dicts()
    assert [(r["units"], r["error"]) for r in rows if r["scope"] == "unit"] == [
        ("0-2, 5", "worker exited"),
        ("4", "not dispatched"),
    ]
    assert [r["execution_run_id"] for r in rows if r["scope"] == "execution"] == [
        failed.delivery_id
    ]
    assert [r["error"] for r in rows if r["scope"] == "step"] == step_errors


def test_reason_stored_only_in_the_result_reports_the_step(
    root: Path, tmp_path: Path
) -> None:
    results, admission, receipts = prepare_scientific(
        inspection_store(root), retained_case(tmp_path, kind="alias")
    )
    commit_receipt(results.committer, receipts[0])
    publish_prepared_step(
        results, admission, infrastructure_error="cleanup unconfirmed"
    )
    rows = inspect_failures(root).to_dicts()
    assert [(row["scope"], row["error"]) for row in rows] == [
        ("step", "cleanup unconfirmed")
    ]


def test_successful_retry_masks_unit_and_step_failures_except_in_history(
    root: Path,
) -> None:
    commit_inspection_attempt(
        root, status="failed", failed_delivery=False, error="worker exited"
    )
    assert inspect_failures(root, pipeline_run_id="source-run").height == 1
    commit_inspection_attempt(root)
    assert inspect_failures(root, pipeline_run_id="source-run").is_empty()
    assert inspect_pipeline(root)["error"].to_list() == [None]
    assert inspect_failures(root)["error"].to_list() == ["worker exited"]


@pytest.mark.parametrize("status", ["succeeded", "pending", "running", "skipped"])
def test_steps_that_did_not_fail_have_no_failure(root: Path, status: str) -> None:
    commit_inspection_attempt(root, status=status)
    assert inspect_failures(root).is_empty()
    assert inspect_pipeline(root)["error"].to_list() == [None]


def test_inspect_pipeline_error_is_one_short_line(root: Path) -> None:
    traceback = (
        "Call <root> [execute]: Traceback (most recent call last):\n"
        '  File "/site-packages/tool.py", line 12, in execute\n'
        "    raise ValueError(msg)\n"
        "    ^^^^^^^^^^^^^^^^^^^^^\n"
        "ValueError: bad value\nsecond line"
    )
    commit_inspection_attempt(
        root, status="failed", error=traceback, failed_delivery=False
    )
    commit_inspection_attempt(
        root, number=1, status="failed", error="x" * 5_000, failed_delivery=False
    )
    traced, long = inspect_pipeline(root)["error"].to_list()
    assert traced == "Call <root> [execute]: ValueError: bad value second line"
    assert long == "x" * 197 + "..."
    assert inspect_failures(root).sort("step")["error"].to_list() == [
        traceback,
        "x" * 5_000,
    ]


def test_inspect_pipeline_error_states_a_shared_unit_error_once() -> None:
    assert _short_error("; ".join(["worker exited"] * 10_000)) == "worker exited"
    assert _short_error(None) is None


def test_inspect_failures_pipeline_run_id_filter(root: Path) -> None:
    one = commit_observed_execution(root, run_id="one")
    commit_observed_execution(root, run_id="other")
    assert inspect_failures(root, pipeline_run_id="one")[
        "execution_run_id"
    ].to_list() == [one]


def test_inspect_step_content_metadata_and_metrics(root: Path) -> None:
    commit_inspection_attempt(
        root,
        outputs={
            "data": [_data(3)],
            "metric": [_metric({"score": 0.123456, "nested": {"energy": -1.23456}})],
        },
    )
    rows = inspect_step(root, 0).sort("artifact_type")
    assert rows["artifact_type"].to_list() == ["csv", "metric"]
    assert rows["name"].to_list() == ["data", "metric"]
    assert "1 rows" in rows["details"][0]
    assert "score" in rows["details"][1]
    metric = inspect_metrics(root, round_digits=4).row(0, named=True)
    assert metric["score"] == 0.1235
    assert metric["nested.energy"] == -1.2346
    assert inspect_metrics(root, 9).is_empty()


def test_inspect_csv_name_step_and_concatenation(root: Path) -> None:
    commit_inspection_attempt(
        root, outputs={"data": [_data(1, name="one.csv"), _data(2, name="two.csv")]}
    )
    commit_inspection_attempt(
        root, number=1, outputs={"data": [_data(3, step=1, name="three.csv")]}
    )
    assert inspect_csv(root, name="one")["value"].to_list() == [1]
    assert inspect_csv(root, step_number=1)["value"].to_list() == [3]
    assert sorted(inspect_csv(root, step_number=0)["value"].to_list()) == [1, 2]
    with pytest.raises(ValueError, match="No matching"):
        inspect_csv(root, name="missing")


def test_inspect_pipeline_forwards_exact_storage_binding(empty_root: Path) -> None:
    committer = open_configured_store(str(empty_root))
    fs = LocalFileSystem()
    options = {"AWS_REGION": "synthetic-region"}
    with patch(
        "artisan.visualization.inspect.open_configured_store", return_value=committer
    ) as opener:
        inspect_pipeline(
            empty_root, files_root=committer.files_root, fs=fs, storage_options=options
        )
    opener.assert_called_once_with(
        str(empty_root),
        files_root=committer.files_root,
        fs=fs,
        storage_options=options,
    )


def test_run_scoped_inspection_projects_cached_outputs_without_cross_run_leaks(
    tmp_path: Path,
) -> None:
    store = build_cache_isolation_store(tmp_path)
    pipeline = inspect_pipeline(store.root, pipeline_run_id=store.current_run)
    assert pipeline["step"].to_list() == [0, 5]
    assert pipeline["produced"].to_list() == ["1 csv", "1 metric"]
    assert inspect_step(store.root, 5, pipeline_run_id=store.current_run)[
        "name"
    ].to_list() == ["source_metric"]
    assert inspect_metrics(store.root, 5, pipeline_run_id=store.current_run).select(
        "step", "score"
    ).row(0) == (5, 0.9)
    assert inspect_csv(
        store.root, name="shared", step_number=0, pipeline_run_id=store.current_run
    )["value"].to_list() == [1]
    assert inspect_pipeline(store.root)["operation"].to_list() == [
        "other_data",
        "other_metric",
    ]
    commit_inspection_attempt(
        store.root,
        run_id=store.current_run,
        number=6,
        reused_execution_id=store.source_metric_execution,
    )
    assert inspect_metrics(store.root, pipeline_run_id=store.current_run).select(
        "step", "score"
    ).rows() == [(5, 0.9), (6, 0.9)]


@pytest.mark.parametrize("success", [True, False])
def test_inspect_commands_reads_an_execution_without_commands(
    root: Path, success: bool
) -> None:
    execution = commit_observed_execution(root, success=success)
    value = inspect_commands(root, execution)
    assert value["execution_run_id"] == execution
    assert value["status"] == "complete"
    assert value["invocations"] == []
    assert value["omitted_invocations"] == 0


def test_inspect_worker_log_reads_the_log_of_one_execution(root: Path) -> None:
    one = commit_observed_execution(root)
    two = commit_observed_execution(root, number=1)
    publish_immutable_bytes(
        LocalFileSystem(), worker_log_path(str(root), one), b"provider one"
    )
    assert inspect_worker_log(root, one) == "provider one"
    assert inspect_worker_log(root, two) is None


def test_inspect_commands_does_not_read_unclaimed_staging(root: Path) -> None:
    staging = root / "staging"
    staging.mkdir()
    pl.DataFrame({"execution_run_id": ["a" * 32]}).write_parquet(
        staging / "executions.parquet"
    )
    with pytest.raises(FileNotFoundError):
        inspect_commands(root, "a" * 32)


def test_inspect_failures_orders_source_times_then_identity(root: Path) -> None:
    start = datetime(2026, 9, 19, tzinfo=UTC)
    ties = [
        commit_observed_execution(root, number=index, timestamp=start)
        for index in (0, 1)
    ]
    newer = commit_observed_execution(
        root, number=2, timestamp=start + timedelta(seconds=1)
    )
    older = commit_observed_execution(
        root, number=3, timestamp=start - timedelta(seconds=1)
    )
    rows = inspect_failures(root)
    assert rows["execution_run_id"].to_list() == [older, *sorted(ties), newer]
    assert rows.schema["timestamp_start"] == pl.Datetime("us", "UTC")


def test_metadata_inspection_does_not_read_external_carriers(
    root: Path, tmp_path: Path
) -> None:
    path = tmp_path / "payload.bin"
    path.write_bytes(b"original bytes")
    artifact = FileRefArtifact.draft(
        str(path), compute_content_digest(path.read_bytes()), path.stat().st_size, 0
    ).finalize()
    commit_inspection_attempt(root, outputs={"file": [artifact]})
    committer = open_configured_store(str(root))
    for carrier in Path(committer.files_root).rglob("*"):
        if carrier.is_file():
            carrier.unlink()
    assert inspect_step(root, 0)["artifact_type"].to_list() == ["file_ref"]
    assert inspect_pipeline(root)["produced"].to_list() == ["1 file_ref"]


def test_build_details_data_rows_and_cols() -> None:
    row = {"row_count": 10, "columns": json.dumps(["x", "y", "z"])}
    assert _build_details("csv", row) == "10 rows, 3 cols"


def test_build_details_data_size_fallback() -> None:
    row = {"row_count": None, "columns": None, "size_bytes": 1_500_000}
    assert _build_details("csv", row) == "1.5 MB"


def test_build_details_data_no_info() -> None:
    row = {"row_count": None, "columns": None, "size_bytes": None}
    assert _build_details("csv", row) == "-"


def test_build_details_file_ref_size() -> None:
    row = {"size_bytes": 2_500}
    assert _build_details("file_ref", row) == "2.5 KB"


def test_build_details_metric_keys() -> None:
    content = json.dumps({"mean": 0.5, "std": 0.1}).encode("utf-8")
    row = {"content": content}
    assert _build_details("metric", row) == "mean, std"


def test_build_details_config_params() -> None:
    content = json.dumps({"lr": 0.01, "epochs": 10, "batch": 32}).encode("utf-8")
    row = {"content": content}
    assert _build_details("config", row) == "3 params"


def test_build_details_unknown_type() -> None:
    assert _build_details("unknown", {}) == "-"


def test_build_details_array_and_inspect_arrays(root: Path) -> None:
    row = {
        "array_name": "pae",
        "dtype": "float32",
        "shape": json.dumps([128, 128]),
        "layout": "dense",
    }
    assert _build_details("array", row) == "pae float32 [128, 128] dense"
    assert _build_details("array", {}) == "-"

    empty = inspect_arrays(root)
    assert empty.is_empty()
    assert empty.columns == [
        "name",
        "artifact_type",
        "step",
        "array_name",
        "n_body",
        "layout",
        "dtype",
        "shape",
        "value_shape",
        "axis_types",
        "axis_names",
        "units",
        "symmetry",
        "missing_semantics",
        "categories",
        "artifact_id",
    ]
    assert empty.schema["shape"] == pl.List(pl.Int64)
    assert empty.schema["axis_names"] == pl.List(pl.String)
    assert empty.schema["categories"] == pl.List(pl.String)

    with pytest.raises(ValueError, match="not an ArrayArtifact"):
        inspect_arrays(root, artifact_type="metric")
    with pytest.raises(ApplicationRegistrationError, match="Unknown artifact type"):
        inspect_arrays(root, artifact_type="missing_type")

    arr = ArrayArtifact.draft_dense(
        "dssp",
        ["helix", "loop"],
        [ArrayAxis(entity_type="residue", length=2, name="seq")],
        dtype="category",
        categories=["helix", "sheet", "loop"],
        units="state",
        original_name="dssp.arrow",
        step_number=0,
    ).finalize()
    arr2 = ArrayArtifact.draft_sparse(
        "contacts",
        [(0, 1)],
        [0.9],
        [
            ArrayAxis(entity_type="residue", length=2, name="query"),
            ArrayAxis(entity_type="residue", length=2),
        ],
        dtype="float32",
        symmetry="unordered",
        original_name="contacts.arrow",
        step_number=1,
    ).finalize()
    commit_inspection_attempt(root, number=0, name="pred_dssp", outputs={"arr": [arr]})
    commit_inspection_attempt(
        root, number=1, name="pred_contacts", outputs={"arr": [arr2]}
    )

    step_rows = inspect_step(root, 0, pipeline_run_id="source-run")
    assert step_rows["details"].to_list() == ["dssp category [2] dense"]

    # Verify axes is projected while binary payload is excluded
    with patch(
        "artisan.visualization.inspect.registered_rows",
        wraps=__import__(
            "artisan.visualization._read", fromlist=["registered_rows"]
        ).registered_rows,
    ) as spy:
        df = inspect_arrays(root, pipeline_run_id="source-run")
    assert spy.call_count >= 1
    for call in spy.call_args_list:
        cols = call.kwargs.get("columns")
        assert cols is not None
        assert "axes" in cols
        assert "payload" not in cols

    assert df.height == 2
    assert df["array_name"].to_list() == ["dssp", "contacts"]
    assert df["axis_names"].to_list() == [["seq"], ["query", None]]
    assert df["categories"].to_list() == [["helix", "sheet", "loop"], None]
    assert inspect_arrays(root, array_name="contacts")["artifact_id"].to_list() == [
        arr2.artifact_id
    ]
    assert (
        inspect_arrays(
            root, artifact_type=ArtifactTypes.ARRAY, pipeline_run_id="source-run"
        ).height
        == 2
    )


def test_inspect_arrays_names_artifacts_of_an_unregistered_type(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    array = ArrayArtifact.draft_dense(
        "scores",
        [1.0, 2.0],
        [ArrayAxis(entity_type="residue", length=2)],
        dtype="float32",
        original_name="scores.arrow",
        step_number=0,
    ).finalize()
    commit_inspection_attempt(
        root, number=0, outputs={"scores": [array], "metrics": [_metric({"value": 1})]}
    )
    for registry in (ArtifactTypeDef, ArtifactTypes):
        monkeypatch.delitem(registry._registry, "array")

    for selection in ({}, {"pipeline_run_id": "source-run"}, {"array_name": "scores"}):
        (row,) = inspect_arrays(root, **selection).to_dicts()
        assert {name: value for name, value in row.items() if value is not None} == {
            "name": array.artifact_id[:16],
            "artifact_type": "array",
            "step": 0,
            "artifact_id": array.artifact_id,
        }
    assert inspect_arrays(root, step_number=1).is_empty()


def test_inspect_metrics_defaults_to_unrounded_exact_values_and_identity_columns(
    root: Path,
) -> None:
    precise = 0.123456789012345
    metric = _metric({"score": precise}, step=0, name="item_metrics.json")
    commit_inspection_attempt(
        root,
        number=0,
        name="score",
        outputs={"metrics": [metric]},
    )

    unrounded = inspect_metrics(root, pipeline_run_id="source-run")
    assert unrounded.columns == [
        "name",
        "step",
        "role",
        "artifact_id",
        "origin_step_number",
        "score",
    ]
    assert unrounded.schema["name"] == pl.String
    assert unrounded.schema["step"] == pl.Int32
    assert unrounded.schema["role"] == pl.String
    assert unrounded.schema["artifact_id"] == pl.String
    assert unrounded.schema["origin_step_number"] == pl.Int32
    row = unrounded.row(0, named=True)
    assert row["name"] == "item"
    assert row["step"] == 0
    assert row["role"] == "metrics"
    assert row["artifact_id"] == metric.artifact_id
    assert row["origin_step_number"] == 0
    assert abs(row["score"] - precise) < 1e-15

    rounded = inspect_metrics(root, pipeline_run_id="source-run", round_digits=3)
    assert rounded["score"].to_list() == [0.123]
    assert rounded.columns == unrounded.columns


def test_inspect_metrics_empty_schema_and_unscoped_vs_run_scoped(
    root: Path, empty_root: Path
) -> None:
    empty = inspect_metrics(empty_root)
    assert empty.is_empty()
    assert dict(empty.schema) == {
        "name": pl.String,
        "step": pl.Int32,
        "role": pl.String,
        "artifact_id": pl.String,
        "origin_step_number": pl.Int32,
    }

    m1 = _metric({"score": 0.9}, step=0, name="b_metrics.json")
    m2 = _metric({"score": 0.4}, step=0, name="a_metrics.json")
    attempt_id, _ = commit_inspection_attempt(
        root,
        run_id="run-1",
        number=0,
        name="eval_step",
        outputs={"primary": [m1], "aux": [m2, m1]},
    )

    # Unscoped scan preserves origin step and null String role
    unscoped = inspect_metrics(root)
    assert unscoped.schema["role"] == pl.String
    assert unscoped.schema["step"] == pl.Int32
    assert unscoped.schema["origin_step_number"] == pl.Int32
    assert unscoped["role"].to_list() == [None, None]
    assert unscoped["name"].to_list() == ["a", "b"]
    assert unscoped["artifact_id"].to_list() == [m2.artifact_id, m1.artifact_id]

    # step_name / role require pipeline_run_id or step_run_id
    with pytest.raises(ValueError, match="pipeline_run_id or step_run_id"):
        inspect_metrics(root, step_name="eval_step")
    with pytest.raises(ValueError, match="pipeline_run_id or step_run_id"):
        inspect_metrics(root, role="primary")

    # Run-scoped preserves distinct roles and sorts by (step, name, role, artifact_id)
    scoped = inspect_metrics(root, pipeline_run_id="run-1")
    assert scoped.select("step", "name", "role", "artifact_id").rows() == [
        (0, "a", "aux", m2.artifact_id),
        (0, "b", "aux", m1.artifact_id),
        (0, "b", "primary", m1.artifact_id),
    ]
    assert inspect_metrics(root, pipeline_run_id="run-1", role="primary")[
        "artifact_id"
    ].to_list() == [m1.artifact_id]
    assert (
        inspect_metrics(
            root, pipeline_run_id="run-1", step_name="eval_step", role="aux"
        ).height
        == 2
    )
    assert inspect_metrics(root, step_run_id=attempt_id, role="primary")[
        "role"
    ].to_list() == ["primary"]
    with pytest.raises(ValueError, match="step name"):
        inspect_metrics(root, step_run_id=attempt_id, step_name="wrong")


@pytest.mark.parametrize(
    "reserved_key",
    ["name", "step", "role", "artifact_id", "origin_step_number"],
)
def test_inspect_metrics_rejects_reserved_column_collision(
    root: Path, reserved_key: str
) -> None:
    commit_inspection_attempt(
        root,
        number=0,
        outputs={"metrics": [_metric({reserved_key: 42, "ok": 1.0})]},
    )
    with pytest.raises(
        ValueError, match=r"read_metric_observations\(\.\.\., layout='tidy'\)"
    ):
        inspect_metrics(root, pipeline_run_id="source-run")


def test_inspect_metrics_reads_publication_export_bundles(
    root: Path, tmp_path: Path
) -> None:
    from artisan.errors import OutcomeSelectionError
    from artisan.storage import ArtifactStore, export_publication

    m1 = _metric({"score": 0.912345}, step=0, name="alpha_metrics.json")
    m2 = _metric({"score": 0.456789}, step=1, name="beta_metrics.json")
    old_attempt, _ = commit_inspection_attempt(
        root,
        run_id="run-1",
        number=0,
        name="first_eval",
        outputs={"primary": [_metric({"score": 0.1}, step=0, name="old.json")]},
    )
    curr_attempt, _ = commit_inspection_attempt(
        root,
        run_id="run-1",
        number=0,
        name="first_eval",
        outputs={"primary": [m1]},
    )
    commit_inspection_attempt(
        root,
        run_id="run-1",
        number=1,
        name="second_eval",
        outputs={"aux": [m2]},
    )

    store = ArtifactStore(root)
    publication = export_publication(store, tmp_path / "pub-metrics", redact=())

    expected_scoped = inspect_metrics(root, pipeline_run_id="run-1")
    for source in (
        store,
        publication,
        publication.directory,
        str(publication.directory),
        f"file://{publication.directory}",
        publication.open_store(),
    ):
        assert inspect_metrics(source, pipeline_run_id="run-1").equals(expected_scoped)

    assert inspect_metrics(
        publication, pipeline_run_id="run-1", step_name="second_eval"
    )["artifact_id"].to_list() == [m2.artifact_id]
    assert inspect_metrics(publication, pipeline_run_id="run-1", role="primary")[
        "artifact_id"
    ].to_list() == [m1.artifact_id]
    assert inspect_metrics(publication, step_run_id=curr_attempt)[
        "artifact_id"
    ].to_list() == [m1.artifact_id]
    assert inspect_metrics(publication, pipeline_run_id="run-1", round_digits=2)[
        "score"
    ].to_list() == [0.91, 0.46]
    unscoped_pub = inspect_metrics(publication)
    assert unscoped_pub.equals(inspect_metrics(root))
    assert unscoped_pub["role"].null_count() == unscoped_pub.height
    assert inspect_metrics(publication, pipeline_run_id="missing").is_empty()

    with pytest.raises(OutcomeSelectionError, match="Historical step attempt"):
        inspect_metrics(publication, step_run_id=old_attempt)
    with pytest.raises(ValueError, match="pipeline_run_id or step_run_id"):
        inspect_metrics(publication, step_name="first_eval")
    with pytest.raises(ValueError, match="cannot be combined"):
        inspect_metrics(store, files_root=tmp_path / "files")


def test_inspect_arrays_and_csv_step_name_and_role_filters(root: Path) -> None:
    c1 = _data(10, step=0, name="a.csv")
    c2 = _data(20, step=1, name="b.csv")
    arr1 = ArrayArtifact.draft_dense(
        "scores",
        [1.0, 2.0],
        [ArrayAxis(entity_type="residue", length=2, name="chain_a")],
        dtype="float32",
        original_name="a.arrow",
        step_number=0,
    ).finalize()
    arr2 = ArrayArtifact.draft_dense(
        "weights",
        [3.0, 4.0],
        [ArrayAxis(entity_type="residue", length=2, name="chain_b")],
        dtype="float32",
        original_name="b.arrow",
        step_number=1,
    ).finalize()

    attempt0, _ = commit_inspection_attempt(
        root,
        run_id="run-1",
        number=0,
        name="stage_a",
        outputs={"primary": [c1, arr1], "secondary": [arr2]},
    )
    commit_inspection_attempt(
        root,
        run_id="run-1",
        number=1,
        name="stage_b",
        outputs={"primary": [c2, arr2]},
    )

    with pytest.raises(ValueError, match="pipeline_run_id or step_run_id"):
        inspect_csv(root, step_name="stage_a")
    with pytest.raises(ValueError, match="pipeline_run_id or step_run_id"):
        inspect_arrays(root, step_name="stage_a")
    with pytest.raises(ValueError, match="pipeline_run_id or step_run_id"):
        inspect_arrays(root, role="primary")

    assert inspect_csv(root, pipeline_run_id="run-1", step_name="stage_a")[
        "value"
    ].to_list() == [10]
    assert inspect_csv(root, pipeline_run_id="run-1", step_name="stage_b")[
        "value"
    ].to_list() == [20]
    assert inspect_csv(root, step_run_id=attempt0, step_name="stage_a")[
        "value"
    ].to_list() == [10]
    with pytest.raises(ValueError, match="step name"):
        inspect_csv(root, step_run_id=attempt0, step_name="wrong")

    assert inspect_arrays(
        root, pipeline_run_id="run-1", step_name="stage_a", role="primary"
    )["artifact_id"].to_list() == [arr1.artifact_id]
    assert inspect_arrays(
        root, pipeline_run_id="run-1", step_name="stage_a", role="secondary"
    )["artifact_id"].to_list() == [arr2.artifact_id]
    assert inspect_arrays(
        root, pipeline_run_id="run-1", step_name="stage_b", role="primary"
    )["artifact_id"].to_list() == [arr2.artifact_id]
    assert inspect_arrays(
        root, step_run_id=attempt0, step_name="stage_a", role="primary"
    )["axis_names"].to_list() == [["chain_a"]]
    with pytest.raises(ValueError, match="step name"):
        inspect_arrays(root, step_run_id=attempt0, step_name="wrong")


def test_inspect_metrics_csv_arrays_repeated_step_name_and_all_steps(
    root: Path, tmp_path: Path
) -> None:
    from artisan.storage import ArtifactStore, export_publication

    c1 = _data(10, step=1, name="step1.csv")
    c2 = _data(20, step=2, name="step2.csv")
    m1 = _metric({"score": 1.0}, step=1, name="m1_metrics.json")
    m2 = _metric({"score": 2.0}, step=2, name="m2_metrics.json")
    a1 = ArrayArtifact.draft_dense(
        "s",
        [1.0],
        [ArrayAxis(entity_type="residue", length=1)],
        dtype="float32",
        original_name="a1.arrow",
        step_number=1,
    ).finalize()
    a2 = ArrayArtifact.draft_dense(
        "s",
        [2.0],
        [ArrayAxis(entity_type="residue", length=1)],
        dtype="float32",
        original_name="a2.arrow",
        step_number=2,
    ).finalize()

    # Run 1: repeated succeeded step_name
    commit_inspection_attempt(
        root,
        run_id="run-ok",
        number=1,
        name="transform",
        outputs={"primary": [c1, m1, a1]},
    )
    commit_inspection_attempt(
        root,
        run_id="run-ok",
        number=2,
        name="transform",
        outputs={"primary": [c2, m2, a2]},
    )
    # Run 2: step 1 succeeded, step 2 failed with same step_name (no fallback!)
    commit_inspection_attempt(
        root,
        run_id="run-fail-retry",
        number=1,
        name="transform",
        outputs={"primary": [c1, m1, a1]},
    )
    commit_inspection_attempt(
        root,
        run_id="run-fail-retry",
        number=2,
        name="transform",
        status="failed",
        error="retry failed",
    )

    store = ArtifactStore(str(root))
    publication = export_publication(store, tmp_path / "bundle", redact=())

    # Contradictory all_steps validation (even when step_name is None)
    for reader in (inspect_metrics, inspect_csv, inspect_arrays):
        with pytest.raises(ValueError, match="all_steps=True"):
            reader(root, step_number=1, all_steps=True)
        with pytest.raises(ValueError, match="all_steps=True"):
            reader(root, step_run_id="a" * 32, all_steps=True)

    # inspect_metrics parity across live store and PublicationExport
    for source in (root, store, publication):
        latest_m = inspect_metrics(
            source, pipeline_run_id="run-ok", step_name="transform"
        )
        assert latest_m["step"].to_list() == [2]
        assert latest_m["score"].to_list() == [2.0]

        all_m = inspect_metrics(
            source, pipeline_run_id="run-ok", step_name="transform", all_steps=True
        )
        assert all_m["step"].to_list() == [1, 2]
        assert all_m["score"].to_list() == [1.0, 2.0]

        failed_m = inspect_metrics(
            source, pipeline_run_id="run-fail-retry", step_name="transform"
        )
        assert failed_m.is_empty()

        failed_m_all = inspect_metrics(
            source,
            pipeline_run_id="run-fail-retry",
            step_name="transform",
            all_steps=True,
        )
        assert failed_m_all["step"].to_list() == [1]

    # inspect_csv
    assert inspect_csv(root, pipeline_run_id="run-ok", step_name="transform")[
        "value"
    ].to_list() == [20]
    assert sorted(
        inspect_csv(
            root, pipeline_run_id="run-ok", step_name="transform", all_steps=True
        )["value"].to_list()
    ) == [10, 20]
    with pytest.raises(ValueError, match="No matching CSV artifacts found"):
        inspect_csv(root, pipeline_run_id="run-fail-retry", step_name="transform")
    assert inspect_csv(
        root, pipeline_run_id="run-fail-retry", step_name="transform", all_steps=True
    )["value"].to_list() == [10]

    # inspect_arrays
    assert inspect_arrays(root, pipeline_run_id="run-ok", step_name="transform")[
        "artifact_id"
    ].to_list() == [a2.artifact_id]
    assert inspect_arrays(
        root, pipeline_run_id="run-ok", step_name="transform", all_steps=True
    )["artifact_id"].to_list() == [a1.artifact_id, a2.artifact_id]
    assert inspect_arrays(
        root, pipeline_run_id="run-fail-retry", step_name="transform"
    ).is_empty()
    assert inspect_arrays(
        root, pipeline_run_id="run-fail-retry", step_name="transform", all_steps=True
    )["artifact_id"].to_list() == [a1.artifact_id]


def test_inspect_failures_includes_pipeline_run_id_and_step_name(root: Path) -> None:
    exec_one = commit_observed_execution(
        root, run_id="run-alpha", number=1, name="alpha_step", error="alpha boom"
    )
    commit_inspection_attempt(
        root,
        run_id="run-beta",
        number=2,
        name="beta_step",
        status="failed",
        failed_delivery=False,
        error="beta crash",
    )
    tracker = RetainedStepTracker(inspection_store(root), "run-gamma")
    record = StepStartRecord(
        step_run_id="f" * 32,
        step_number=3,
        step_name="gamma_step",
        operation_class="synthetic.Gamma",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]",
        output_types_json="{}",
    )
    tracker.create_attempt(record)
    tracker.transition(record.step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    tracker.transition(
        record.step_run_id,
        StepStatus.RUNNING,
        StepStatus.FAILED,
        result=StepResult(
            step_run_id=record.step_run_id,
            step_number=3,
            step_name="gamma_step",
            status=StepStatus.FAILED,
            error="gamma input error",
        ),
    )

    unscoped = inspect_failures(root)
    assert "pipeline_run_id" in unscoped.columns
    assert "step_name" in unscoped.columns
    assert set(
        unscoped.select("pipeline_run_id", "step", "step_name", "scope").rows()
    ) == {
        ("run-alpha", 1, "alpha_step", "execution"),
        ("run-beta", 2, "beta_step", "unit"),
        ("run-gamma", 3, "gamma_step", "step"),
    }

    # Scoped run query returns only that run's failure with run/step identity intact.
    scoped = inspect_failures(root, pipeline_run_id="run-alpha")
    assert scoped.select(
        "pipeline_run_id", "step", "step_name", "execution_run_id"
    ).rows() == [("run-alpha", 1, "alpha_step", exec_one)]

    # Cross-run reuse of a partial failure attributes unscoped rows to origin and
    # run-scoped rows to the current run's logical step and step_name.
    reused_root = root.parent / "reused_delta"
    committer = inspection_store(reused_root)
    case = retained_case(root.parent / "reused_case", kind="alias")
    src_res, src_adm, src_rec = prepare_scientific(
        committer,
        case,
        pipeline_run_id="run-origin",
        step_run_id="1" * 32,
        step_number=2,
        step_name="origin_step",
        count=2,
    )
    commit_receipt(committer, src_rec[0])
    failed_del = DeliveryIdentity.new(src_adm.assignments[1].attempt)
    publish_prepared_step(
        src_res,
        src_adm,
        failures={1: StepUnitFailure(error="origin boom", failed_delivery=failed_del)},
    )
    cur_res, cur_adm, _ = prepare_scientific(
        committer,
        case,
        pipeline_run_id="run-reused",
        step_run_id="2" * 32,
        step_number=2,
        step_name="reused_step",
        count=2,
    )
    hit = lookup_prepared_step_hit(cur_res, cur_adm, CachePolicy.STEP_COMPLETED)
    assert hit is not None
    reuse_prepared_step(cur_res, cur_adm, hit)

    assert inspect_failures(reused_root).select(
        "pipeline_run_id", "step", "step_name", "execution_run_id"
    ).rows() == [("run-origin", 2, "origin_step", failed_del.delivery_id)]
    assert inspect_failures(reused_root, pipeline_run_id="run-reused").select(
        "pipeline_run_id", "step", "step_name", "execution_run_id"
    ).rows() == [("run-reused", 2, "reused_step", failed_del.delivery_id)]


def test_inspect_readers_accept_pathlike_delta_and_files_root(
    root: Path,
) -> None:
    from artisan.visualization import inspect_membership

    files_root = root.parent / "files"
    csv_art = _data(7, step=0, name="item.csv")
    metric_art = _metric({"score": 0.5}, step=0, name="item_metrics.json")
    arr_art = ArrayArtifact.draft_dense(
        "vals",
        [1.0],
        [ArrayAxis(entity_type="residue", length=1, name="x")],
        dtype="float32",
        original_name="arr.arrow",
        step_number=0,
    ).finalize()
    commit_inspection_attempt(
        root,
        run_id="path-run",
        number=0,
        name="step0",
        outputs={"csv": [csv_art], "metric": [metric_art], "arr": [arr_art]},
    )

    assert inspect_pipeline(root, files_root=files_root).height == 1
    assert inspect_failures(root, files_root=files_root).is_empty()
    assert inspect_step(root, 0, files_root=files_root).height == 3
    assert inspect_metrics(root, files_root=files_root).height == 1
    assert inspect_csv(root, files_root=files_root)["value"].to_list() == [7]
    assert inspect_arrays(root, files_root=files_root).height == 1
    assert inspect_membership(root, files_root=files_root).height == 3
