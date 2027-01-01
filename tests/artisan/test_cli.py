"""Tests for the artisan CLI entry point."""

from __future__ import annotations

import json
import os
import tempfile
from enum import StrEnum, auto
from pathlib import Path
from typing import Any, ClassVar
from unittest.mock import MagicMock

import pytest
from fixtures.retained_inspection import commit_inspection_attempt
from fsspec.implementations.local import LocalFileSystem
from pydantic import BaseModel, Field

from artisan.cli import main
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.specs.input_models import ExecuteInput
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec

_RUNNER_OUTPUTS: dict[str, OutputSpec] = {
    "result": OutputSpec(
        artifact_type=ArtifactTypes.CSV,
        derives_from={"inputs": []},
    ),
}


class RunnerOp(OperationDefinition):
    """op-run fixture: records its inputs and writes a marker file."""

    class OutputRole(StrEnum):
        result = auto()

    name: ClassVar[str] = "cli_runner_op_test"
    description: ClassVar[str] = "Writes marker.txt and records its inputs"
    run_function_as_command: ClassVar[bool] = True
    inputs: ClassVar[dict[str, InputSpec]] = {}
    outputs: ClassVar[dict[str, OutputSpec]] = _RUNNER_OUTPUTS

    seen: ClassVar[list[dict[str, Any]]] = []

    class Params(BaseModel):
        text: str = Field(default="hi", description="Marker file content.")

    params: Params = Params()

    def execute_function(self, inputs: ExecuteInput) -> None:
        type(self).seen.append(dict(inputs.inputs))
        Path(inputs.execute_dir, "marker.txt").write_text(self.params.text)


class ReturningOp(OperationDefinition):
    """op-run fixture violating the None-return contract."""

    class OutputRole(StrEnum):
        result = auto()

    name: ClassVar[str] = "cli_returning_op_test"
    description: ClassVar[str] = "Returns a value — contract violation"
    run_function_as_command: ClassVar[bool] = True
    inputs: ClassVar[dict[str, InputSpec]] = {}
    outputs: ClassVar[dict[str, OutputSpec]] = _RUNNER_OUTPUTS

    def execute_function(self, inputs: ExecuteInput) -> Any:
        return {"oops": 1}


class TestOpRun:
    """The run_function_as_command runner — module:Qualname, no registry discovery."""

    def test_happy_path_writes_to_execute_dir(self, tmp_path):
        rc = main(
            [
                "op",
                "run",
                f"{__name__}:RunnerOp",
                "--params",
                '{"text": "from-params"}',
                "--inputs",
                '{"source": ["/a.csv"]}',
                "--execute-dir",
                str(tmp_path),
            ]
        )

        assert rc == 0
        assert (tmp_path / "marker.txt").read_text() == "from-params"
        assert [p.name for p in tmp_path.iterdir()] == ["marker.txt"]

    def test_removes_log_tempfile(self, tmp_path, monkeypatch):
        output_dir = tmp_path / "output"
        output_dir.mkdir()
        log_paths: list[Path] = []
        real_mkstemp = tempfile.mkstemp

        def tracked_mkstemp(*, prefix: str, suffix: str) -> tuple[int, str]:
            fd, path = real_mkstemp(prefix=prefix, suffix=suffix, dir=tmp_path)
            log_paths.append(Path(path))
            return fd, path

        monkeypatch.setattr("artisan.cli.tempfile.mkstemp", tracked_mkstemp)

        rc = main(
            [
                "op",
                "run",
                f"{__name__}:RunnerOp",
                "--execute-dir",
                str(output_dir),
            ]
        )

        assert rc == 0
        assert len(log_paths) == 1
        assert not log_paths[0].exists()

    def test_bare_str_input_delivered_as_one_element_list(self, tmp_path):
        """The wire's one-file-per-role shape is re-wrapped: str -> [str]."""
        RunnerOp.seen.clear()

        rc = main(
            [
                "op",
                "run",
                f"{__name__}:RunnerOp",
                "--inputs",
                '{"source": "/a.csv"}',
                "--execute-dir",
                str(tmp_path),
            ]
        )

        assert rc == 0
        assert RunnerOp.seen == [{"source": ["/a.csv"]}]

    def test_list_input_passes_through_unchanged(self, tmp_path):
        RunnerOp.seen.clear()

        rc = main(
            [
                "op",
                "run",
                f"{__name__}:RunnerOp",
                "--inputs",
                '{"source": ["/a.csv", "/b.csv"]}',
                "--execute-dir",
                str(tmp_path),
            ]
        )

        assert rc == 0
        assert RunnerOp.seen == [{"source": ["/a.csv", "/b.csv"]}]

    def test_non_path_input_value_rejected(self, tmp_path, capsys):
        rc = main(
            [
                "op",
                "run",
                f"{__name__}:RunnerOp",
                "--inputs",
                '{"source": 5}',
                "--execute-dir",
                str(tmp_path),
            ]
        )

        assert rc == 1
        err = capsys.readouterr().err
        assert "source" in err
        assert "file path" in err

    def test_non_none_return_rejected(self, tmp_path, capsys, monkeypatch):
        fd, log_path = tempfile.mkstemp(dir=tmp_path)
        os.close(fd)
        monkeypatch.setattr(
            "artisan.cli.tempfile.mkstemp",
            lambda **_kwargs: (os.open(log_path, os.O_RDWR), log_path),
        )
        rc = main(
            ["op", "run", f"{__name__}:ReturningOp", "--execute-dir", str(tmp_path)]
        )

        assert rc == 1
        assert "return None" in capsys.readouterr().err
        assert not Path(log_path).exists()

    def test_bad_target_exits_nonzero(self, capsys):
        rc = main(["op", "run", "no.such.module:Nope"])

        assert rc == 1
        assert capsys.readouterr().err

    def test_target_without_colon_exits_nonzero(self, capsys):
        rc = main(["op", "run", "not-a-target"])

        assert rc == 1
        assert "module:Qualname" in capsys.readouterr().err


def _seed_steps(root: Path, run_ids: list[str]) -> None:
    from uuid import uuid4

    from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
    from artisan.schemas.orchestration.step_start_record import StepStartRecord
    from artisan.storage.io.retained_store import create_retained_store

    committer = create_retained_store(
        str(root),
        str(root.parent / "files"),
        fs=LocalFileSystem(),
    )
    for run_id in run_ids:
        tracker = RetainedStepTracker(committer, run_id)
        record = StepStartRecord(
            step_run_id=uuid4().hex,
            step_number=1,
            step_name="empty-step",
            operation_class="synthetic.Empty",
            params_json="{}",
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json="[]",
            output_types_json="{}",
        )
        tracker.create_attempt(record)
        tracker.skip_pending(record.step_run_id)


class TestOpList:
    """artisan op list."""

    def test_json_lists_registered_ops(self, capsys):
        rc = main(["op", "list", "--json"])

        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        names = [item["name"] for item in payload["items"]]
        assert "filter" in names
        assert "cli_runner_op_test" in names

    def test_kind_filter(self, capsys):
        rc = main(["op", "list", "--kind", "curator", "--json"])

        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["items"]
        assert all(item["kind"] == "curator" for item in payload["items"])

    def test_query_filter(self, capsys):
        rc = main(["op", "list", "--query", "cli_runner_op", "--json"])

        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert [item["name"] for item in payload["items"]] == ["cli_runner_op_test"]

    def test_human_mode(self, capsys):
        rc = main(["op", "list"])

        assert rc == 0
        out = capsys.readouterr().out
        assert "cli_runner_op_test" in out


class TestOpDescribe:
    """artisan op describe."""

    def test_json_metadata(self, capsys):
        rc = main(["op", "describe", "cli_runner_op_test", "--json"])

        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["name"] == "cli_runner_op_test"
        assert "params_schema" in payload
        assert "examples" in payload

    def test_unknown_op_emits_envelope(self, capsys):
        rc = main(["op", "describe", "cli_runner_op_tset", "--json"])

        assert rc == 1
        envelope = json.loads(capsys.readouterr().out)
        assert envelope["code"] == "unknown_operation"
        assert "cli_runner_op_test" in envelope["suggestions"]
        assert "--load-module" in envelope["hint"]
        assert "artisan.operations.examples" in envelope["hint"]

    def test_describe_supports_class_name_and_enriched_fields(self, capsys):
        rc = main(["op", "describe", "IngestCSV", "--json"])

        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["name"] == "ingest_csv"
        assert payload["class_name"] == "IngestCSV"
        assert payload["import_path"] == "artisan.operations.curator:IngestCSV"
        assert payload["group_by"] is None
        assert payload["independent_input_streams"] is False
        assert payload["has_command_environment"] is False
        assert (
            'pipeline.run(IngestCSV, inputs=["/path/to/file.csv", ...])'
            in (payload["inputs"]["file"]["description"])
        )

    def test_unknown_op_human_mode_uses_stderr(self, capsys):
        rc = main(["op", "describe", "no_such_op_anywhere"])

        assert rc == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "no_such_op_anywhere" in captured.err

    def test_composite_list_describe_and_retention_cli(self, capsys):
        from artisan.composites.examples import GenerateAndScore

        _ = GenerateAndScore

        rc = main(["op", "list", "--kind", "composite", "--json"])
        assert rc == 0
        listed = json.loads(capsys.readouterr().out)
        assert any(item["name"] == "generate_and_score" for item in listed["items"])
        assert all(item["kind"] == "composite" for item in listed["items"])

        rc = main(["op", "list", "--kind", "composite"])
        assert rc == 0
        human_list = capsys.readouterr().out
        assert "generate_and_score" in human_list
        assert "composite " in human_list

        rc = main(
            [
                "op",
                "describe",
                "generate_and_score",
                "--params",
                '{"count": 3}',
                "--json",
            ]
        )
        assert rc == 0
        recompiled = json.loads(capsys.readouterr().out)
        assert recompiled["composition"]["status"] == "compiled_params"
        assert len(recompiled["composition"]["ephemeral_outputs"]) == 1
        gen_call = recompiled["composition"]["calls"][0]
        assert gen_call["operation"] == "data_generator"
        assert gen_call["params"]["count"] == 3

    def test_describe_params_errors_emit_structured_envelopes(self, capsys):
        from artisan.composites.examples import GenerateAndScore

        _ = GenerateAndScore

        rc = main(
            ["op", "describe", "generate_and_score", "--params", "{bad", "--json"]
        )
        assert rc == 1
        assert json.loads(capsys.readouterr().out)["code"] == "param_type_mismatch"

        rc = main(["op", "describe", "generate_and_score", "--params", "[1]", "--json"])
        assert rc == 1
        assert json.loads(capsys.readouterr().out)["code"] == "param_type_mismatch"

        rc = main(
            [
                "op",
                "describe",
                "cli_runner_op_test",
                "--params",
                '{"text": "x"}',
                "--json",
            ]
        )
        assert rc == 1
        assert json.loads(capsys.readouterr().out)["code"] == "param_type_mismatch"

        rc = main(
            [
                "op",
                "describe",
                "generate_and_score",
                "--params",
                '{"unknown_field": 1}',
                "--json",
            ]
        )
        assert rc == 1
        assert json.loads(capsys.readouterr().out)["code"] == "param_type_mismatch"


class TestRuns:
    """artisan runs."""

    def test_missing_delta_root_emits_envelope(self, capsys, monkeypatch):
        monkeypatch.delenv("ARTISAN_DELTA_ROOT", raising=False)
        rc = main(["runs", "--json"])

        assert rc == 1
        envelope = json.loads(capsys.readouterr().out)
        assert envelope["code"] == "delta_root_unset"

        assert main(["runs"]) == 1
        assert capsys.readouterr().err.endswith(f"\nHint: {envelope['hint']}\n")

    def test_lists_seeded_runs(self, tmp_path, capsys):
        _seed_steps(tmp_path, ["run-a", "run-b"])
        rc = main(["runs", "--delta-root", str(tmp_path), "--json"])

        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        by_id = {item["pipeline_run_id"]: item for item in payload["items"]}
        assert set(by_id) == {"run-a", "run-b"}
        assert by_id["run-a"]["status"] == "skipped"
        assert by_id["run-a"]["has_failures"] is False
        assert by_id["run-a"]["started_at"]

    def test_env_var_fallback(self, tmp_path, capsys, monkeypatch):
        _seed_steps(tmp_path, ["run-a"])
        monkeypatch.setenv("ARTISAN_DELTA_ROOT", str(tmp_path))
        rc = main(["runs", "--json"])

        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert len(payload["items"]) == 1


class TestFailures:
    """artisan failures."""

    def test_empty_store_returns_empty_report(self, tmp_path, capsys):
        _seed_steps(tmp_path, [])
        rc = main(["failures", "--delta-root", str(tmp_path), "--json"])

        assert rc == 0
        assert json.loads(capsys.readouterr().out) == {"items": []}

    def test_failure_without_an_execution_keeps_its_reason(self, tmp_path, capsys):
        error = "Packed local worker exited before completing its units"
        commit_inspection_attempt(
            tmp_path, status="failed", failed_delivery=False, error=error
        )
        arguments = ["failures", "--delta-root", str(tmp_path)]

        assert main([*arguments, "--json"]) == 0
        (item,) = json.loads(capsys.readouterr().out)["items"]
        assert (item["scope"], item["units"], item["error"]) == ("unit", "0", error)
        assert item["execution_run_id"] is None

        assert main(arguments) == 0
        table = capsys.readouterr().out
        assert all(name in table for name in ("scope", "units", "error", "Packed"))

    def test_human_table_does_not_truncate_triage_columns(
        self, tmp_path, capsys, monkeypatch
    ):
        import polars as pl

        exec_id = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4"
        long_error = (
            "RuntimeError: input dataset failed validation because column "
            "'coordinate_z' contained NaN values at row 128"
        )
        log_fragment = f"20260101/20260101T120000123456Z_{exec_id}.log"
        frame = pl.DataFrame(
            {
                "step": [1],
                "operation": ["data_transformer"],
                "scope": ["execution"],
                "execution_run_id": [exec_id],
                "timestamp_start": ["2026-01-01T12:00:00Z"],
                "code": ["op_execute_failed"],
                "field": [None],
                "suggestions": [None],
                "units": [None],
                "error": [long_error],
                "log": [log_fragment],
            }
        )
        monkeypatch.setattr(
            "artisan.visualization.inspect.inspect_failures",
            MagicMock(return_value=frame),
        )

        assert main(["failures", "--delta-root", str(tmp_path)]) == 0
        table = capsys.readouterr().out
        assert exec_id in table
        assert long_error in table
        assert log_fragment in table


class TestProvenance:
    """CLI formatting and routing; retained-reader traversal is tested separately."""

    @pytest.mark.parametrize(
        ("direction", "depth", "truncated"),
        [("backward", 3, False), ("forward", 1, True)],
    )
    def test_edge_response(
        self, tmp_path, capsys, monkeypatch, direction, depth, truncated
    ):
        from artisan.provenance.reader import ProvenanceEdges

        edges = [
            {
                "source_artifact_id": "a" * 32,
                "source_artifact_type": "csv",
                "source_original_name": "input_a",
                "target_artifact_id": "b" * 32,
                "target_artifact_type": "metric",
                "target_original_name": "score_b",
            }
        ]
        read = MagicMock(
            return_value=ProvenanceEdges(
                artifact_id="b" * 32,
                artifact_type="metric",
                original_name="score_b",
                direction=direction,
                depth=depth,
                edges=edges,
                truncated=truncated,
            )
        )
        monkeypatch.setattr("artisan.provenance.provenance_edges", read)
        assert (
            main(
                [
                    "provenance",
                    "b" * 32,
                    "--delta-root",
                    str(tmp_path),
                    "--direction",
                    direction,
                    "--depth",
                    str(depth),
                    "--json",
                ]
            )
            == 0
        )
        payload = json.loads(capsys.readouterr().out)
        assert payload["artifact_type"] == "metric"
        assert payload["original_name"] == "score_b"
        assert payload["edges"] == edges
        assert payload["truncated"] is truncated
        assert read.call_args.kwargs["direction"] == direction
        assert read.call_args.kwargs["depth"] == depth

    @pytest.mark.parametrize("bad_id", ["a" * 32, "a" * 8])
    def test_unknown_or_truncated_artifact_id_fails_fast(
        self, tmp_path, capsys, bad_id
    ):
        _seed_steps(tmp_path, [])
        assert (
            main(["provenance", bad_id, "--delta-root", str(tmp_path), "--json"]) == 1
        )
        envelope = json.loads(capsys.readouterr().out)
        assert envelope["code"] == "outcome_selection_invalid"
        assert envelope["field"] == "artifact_id"
        assert bad_id in envelope["message"]
        assert "truncated" in envelope["hint"].lower()

        assert main(["provenance", bad_id, "--delta-root", str(tmp_path)]) == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert bad_id in captured.err
        assert "truncated" in captured.err.lower()

    def test_committed_root_artifact_succeeds_with_empty_backward_edges(
        self, tmp_path, capsys
    ):
        from artisan.operations.examples.data_generator import DataGenerator
        from artisan.orchestration import PipelineManager
        from artisan.visualization.inspect import inspect_membership

        delta_root = tmp_path / "delta"
        staging_root = tmp_path / "staging"
        with PipelineManager.create(
            name="prov_root",
            delta_root=str(delta_root),
            staging_root=str(staging_root),
            display=False,
        ) as pipeline:
            pipeline.run(DataGenerator, params={"count": 1})
        artifact_id = str(inspect_membership(str(delta_root))["artifact_id"][0])

        assert (
            main(
                [
                    "provenance",
                    artifact_id,
                    "--delta-root",
                    str(delta_root),
                    "--direction",
                    "backward",
                    "--json",
                ]
            )
            == 0
        )
        payload = json.loads(capsys.readouterr().out)
        assert payload["artifact_id"] == artifact_id
        assert payload["artifact_type"] == "csv"
        assert payload["original_name"] is not None
        assert payload["edges"] == []

        assert (
            main(
                [
                    "provenance",
                    artifact_id[:8],
                    "--delta-root",
                    str(delta_root),
                    "--json",
                ]
            )
            == 1
        )
        envelope = json.loads(capsys.readouterr().out)
        assert envelope["code"] == "outcome_selection_invalid"


@pytest.mark.parametrize("apply", [False, True])
def test_store_repair_passes_independent_staging_controls(tmp_path, monkeypatch, apply):
    from artisan.storage.io import repair
    from artisan.storage.io.repair import RepairReport

    repair_mock = MagicMock(return_value=RepairReport(items=()))
    monkeypatch.setattr(repair, "repair_store", repair_mock)
    arguments = [
        "store",
        "repair",
        "--delta-root",
        str(tmp_path / "delta"),
        "--staging-root",
        str(tmp_path / "staging"),
        "--preserve-staging",
        "--files-root",
        str(tmp_path / "files"),
        "--json",
    ]
    if apply:
        arguments.append("--apply")
    assert main(arguments) == 0
    kwargs = repair_mock.call_args.kwargs
    assert kwargs["apply"] is apply
    assert "recover_staging" not in kwargs
    assert kwargs["preserve_staging"] is True
    assert kwargs["files_root"] == str(tmp_path / "files")


@pytest.mark.parametrize("flag", ["--abandon", "--reason", "--recover-staging"])
def test_store_repair_rejects_removed_actions_before_io(
    tmp_path, monkeypatch, capsys, flag
):
    from artisan.storage.io import repair

    repair_mock = MagicMock()
    monkeypatch.setattr(repair, "repair_store", repair_mock)
    with pytest.raises(SystemExit) as caught:
        main(
            [
                "store",
                "repair",
                "--delta-root",
                str(tmp_path / "delta"),
                "--staging-root",
                str(tmp_path / "staging"),
                flag,
            ]
        )
    assert caught.value.code == 2
    assert "unrecognized arguments" in capsys.readouterr().err
    repair_mock.assert_not_called()


def test_store_repair_rejected_application_performs_no_repair(
    tmp_path, monkeypatch, capsys
):
    repair = MagicMock(side_effect=AssertionError("repair before bootstrap"))
    monkeypatch.setattr("artisan.storage.io.repair.repair_store", repair)
    code = main(
        [
            "store",
            "repair",
            "--delta-root",
            str(tmp_path / "delta"),
            "--staging-root",
            str(tmp_path / "staging"),
            "--load-module",
            "missing_cli_repair_application",
            "--apply",
            "--json",
        ]
    )
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_type"] == "config"
    assert payload["code"] == "application_registration_failed"
    assert "corrupt" not in json.dumps(payload)
    repair.assert_not_called()


@pytest.mark.parametrize("vacuum", [False, True])
def test_store_gc_forwards_vacuum_and_files_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    vacuum: bool,
) -> None:
    from artisan.storage.io import repair
    from artisan.storage.io.repair import GCReport

    expected = GCReport(
        removed_provenance_rows=2,
        removed_artifact_rows=1,
        removed_carrier_files=3,
        removed_temp_files=1,
        vacuumed_tables=("artifacts/index",) if vacuum else (),
    )
    gc_mock = MagicMock(return_value=expected)
    monkeypatch.setattr(repair, "gc_store", gc_mock)
    arguments = [
        "store",
        "gc",
        "--delta-root",
        str(tmp_path / "delta"),
        "--files-root",
        str(tmp_path / "files"),
        "--json",
    ]
    if vacuum:
        arguments.append("--vacuum")
    assert main(arguments) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["removed_provenance_rows"] == 2
    assert payload["removed_artifact_rows"] == 1
    assert payload["removed_carrier_files"] == 3
    assert payload["removed_temp_files"] == 1
    assert payload["vacuumed_tables"] == (["artifacts/index"] if vacuum else [])
    kwargs = gc_mock.call_args.kwargs
    assert kwargs["delta_root"] == str(tmp_path / "delta")
    assert kwargs["files_root"] == str(tmp_path / "files")
    assert kwargs["vacuum"] is vacuum
    assert kwargs["dry_run"] is False


def test_store_gc_forwards_dry_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from artisan.storage.io import repair
    from artisan.storage.io.repair import GCReport

    expected = GCReport(
        removed_provenance_rows=1,
        removed_artifact_rows=2,
        removed_carrier_files=0,
        removed_temp_files=0,
        vacuumed_tables=(),
    )
    gc_mock = MagicMock(return_value=expected)
    monkeypatch.setattr(repair, "gc_store", gc_mock)
    assert (
        main(
            [
                "store",
                "gc",
                "--delta-root",
                str(tmp_path / "delta"),
                "--dry-run",
                "--json",
            ]
        )
        == 0
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["removed_artifact_rows"] == 2
    assert gc_mock.call_args.kwargs["dry_run"] is True
    assert gc_mock.call_args.kwargs["vacuum"] is False


def test_store_gc_on_empty_store_returns_zero_counts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    delta_root = tmp_path / "delta"
    _seed_steps(delta_root, [])
    assert main(["store", "gc", "--delta-root", str(delta_root), "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload == {
        "removed_provenance_rows": 0,
        "removed_artifact_rows": 0,
        "removed_carrier_files": 0,
        "removed_temp_files": 0,
        "vacuumed_tables": [],
    }


@pytest.mark.parametrize(
    ("command", "expected_code", "expected_name"),
    [
        (["op", "list", "--query", "cli_runner_op_test"], 0, "cli_runner_op_test"),
        (["op", "describe", "cli_runner_op_test"], 0, "cli_runner_op_test"),
        (["op", "describe", "no_such_op_anywhere"], 1, None),
    ],
)
def test_operation_diagnostics_leave_one_json_response(
    command: list[str],
    expected_code: int,
    expected_name: str | None,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    from artisan import registry

    discover = registry.discover

    def noisy_discover(*args: Any, **kwargs: Any) -> Any:
        print("python discovery diagnostic", end="")
        os.write(1, b"native discovery diagnostic\n")
        return discover(*args, **kwargs)

    monkeypatch.setattr(registry, "discover", noisy_discover)
    assert main([*command, "--json"]) == expected_code
    output = capfd.readouterr()
    assert "python discovery diagnostic" in output.err
    assert "native discovery diagnostic" in output.err
    assert output.out.count("\n") == 1
    payload = json.loads(output.out)
    if expected_code:
        assert payload["code"] == "unknown_operation"
    elif command[1] == "list":
        assert [item["name"] for item in payload["items"]] == [expected_name]
    else:
        assert payload["name"] == expected_name


@pytest.mark.parametrize("failure", [False, True])
def test_store_bootstrap_diagnostics_leave_one_json_response(
    failure: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    from artisan.registry import discovery

    _seed_steps(tmp_path, ["bootstrap-run"])
    bootstrap = discovery.bootstrap_applications

    def noisy_bootstrap(*args: Any, **kwargs: Any) -> Any:
        print("python bootstrap diagnostic", end="")
        os.write(1, b"native bootstrap diagnostic\n")
        if failure:
            message = "missing test store"
            raise FileNotFoundError(message)
        return bootstrap(*args, **kwargs)

    monkeypatch.setattr(discovery, "bootstrap_applications", noisy_bootstrap)
    assert main(["runs", "--delta-root", str(tmp_path), "--json"]) == int(failure)
    output = capfd.readouterr()
    assert "python bootstrap diagnostic" in output.err
    assert "native bootstrap diagnostic" in output.err
    assert output.out.count("\n") == 1
    payload = json.loads(output.out)
    if failure:
        assert payload["code"] == "store_not_found"
    else:
        assert [item["pipeline_run_id"] for item in payload["items"]] == [
            "bootstrap-run"
        ]


def test_serialization_diagnostics_stay_on_stderr(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    from artisan import cli

    render = cli._render

    def noisy_render(*args: Any, **kwargs: Any) -> Any:
        print("python serializer diagnostic")
        os.write(1, b"native serializer diagnostic\n")
        return render(*args, **kwargs)

    monkeypatch.setattr(cli, "_render", noisy_render)
    assert main(["op", "describe", "cli_runner_op_test", "--json"]) == 0
    output = capfd.readouterr()
    assert "python serializer diagnostic" in output.err
    assert "native serializer diagnostic" in output.err
    assert json.loads(output.out)["name"] == "cli_runner_op_test"


def test_unexpected_cli_failure_restores_python_and_native_stdout(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    from artisan import registry

    failure = RuntimeError("reader bug")

    def broken_describe(*args: Any, **kwargs: Any) -> Any:
        print("python failure diagnostic", end="")
        os.write(1, b"native failure diagnostic\n")
        raise failure

    monkeypatch.setattr(registry, "describe", broken_describe)
    with pytest.raises(RuntimeError) as exc_info:
        main(["op", "describe", "cli_runner_op_test", "--json"])
    assert exc_info.value is failure
    output = capfd.readouterr()
    assert output.out == ""
    assert "python failure diagnostic" in output.err
    assert "native failure diagnostic" in output.err
    print("restored python stdout", flush=True)
    os.write(1, b"restored native stdout\n")
    restored = capfd.readouterr()
    assert restored.out == "restored python stdout\nrestored native stdout\n"
    assert restored.err == ""


@pytest.mark.parametrize(
    "command",
    [
        ["modal", "deploy"],
        ["docker", "build"],
        ["environment", "prepare"],
        ["op", "image"],
    ],
)
def test_removed_operation_deployment_commands_reject_during_parsing(command, capsys):
    with pytest.raises(SystemExit) as caught:
        main(command)
    assert caught.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


def test_op_list_and_describe_accept_load_module_and_expand_catalog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    pkg = tmp_path / "cli_catalog_app"
    pkg.mkdir()
    (pkg / "__init__.py").write_text(
        '__artisan_operations__ = ("cli_catalog_app.sample_op",)\n'
    )
    (pkg / "sample_op.py").write_text(
        "from artisan.operations.base import OperationDefinition\n"
        "class CliCatalogSampleOp(OperationDefinition):\n"
        "    name = 'cli_catalog_sample'\n"
        "    description = 'Discovered via --load-module'\n"
        "    def execute_function(self, inputs):\n"
        "        return None\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delenv("ARTISAN_LOAD_MODULES", raising=False)

    assert (
        main(
            [
                "op",
                "list",
                "--load-module",
                "cli_catalog_app",
                "--query",
                "cli_catalog_sample",
                "--json",
            ]
        )
        == 0
    )
    listed = json.loads(capfd.readouterr().out)
    assert [item["name"] for item in listed["items"]] == ["cli_catalog_sample"]

    assert (
        main(
            [
                "op",
                "describe",
                "cli_catalog_sample",
                "--load-module",
                "cli_catalog_app",
                "--json",
            ]
        )
        == 0
    )
    described = json.loads(capfd.readouterr().out)
    assert described["name"] == "cli_catalog_sample"
    assert described["source_module"] == "cli_catalog_app.sample_op"


class TestReuse:
    """artisan reuse."""

    def test_reuse_json_and_human_output_with_step_selectors(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from artisan.schemas.execution.cache_reuse import CacheReuse
        from artisan.visualization.reuse import ReuseExplanation

        explanation = ReuseExplanation(
            pipeline_run_id="run-2",
            step_name="transform",
            step_number=1,
            step_run_id="2" * 32,
            operation="synthetic.Op",
            cache_reuse=CacheReuse(no_match=2),
            compared_pipeline_run_id="run-1",
            compared_step_run_id="1" * 32,
            software_changed=False,
            settings_changed=["params.scale_factor"],
            inputs_changed=[],
            note=None,
        )
        reader = MagicMock(return_value=explanation)
        monkeypatch.setattr("artisan.visualization.reuse.explain_reuse", reader)

        # --step with name
        rc = main(
            [
                "reuse",
                "run-2",
                "--delta-root",
                str(tmp_path),
                "--step",
                "transform",
                "--json",
            ]
        )
        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["settings_changed"] == ["params.scale_factor"]
        assert reader.call_args.kwargs["step_name"] == "transform"
        assert reader.call_args.kwargs["step_number"] is None

        # --step with digits parses as step_number
        rc = main(
            [
                "reuse",
                "run-2",
                "--delta-root",
                str(tmp_path),
                "--step",
                "1",
                "--json",
            ]
        )
        assert rc == 0
        capsys.readouterr()
        assert reader.call_args.kwargs["step_name"] is None
        assert reader.call_args.kwargs["step_number"] == 1

        # explicit --step-name / --step-number / --step-run-id and human output
        rc = main(
            [
                "reuse",
                "run-2",
                "--delta-root",
                str(tmp_path),
                "--step-name",
                "transform",
                "--step-number",
                "1",
                "--step-run-id",
                "2" * 32,
            ]
        )
        assert rc == 0
        human = capsys.readouterr().out
        assert '"params.scale_factor"' in human
        assert "Showing latest step by default" not in human
        assert reader.call_args.kwargs["step_name"] == "transform"
        assert reader.call_args.kwargs["step_number"] == 1
        assert reader.call_args.kwargs["step_run_id"] == "2" * 32

        # default (no step selector) passes None and remains pure JSON under --json
        rc = main(["reuse", "run-2", "--delta-root", str(tmp_path), "--json"])
        assert rc == 0
        default_json = json.loads(capsys.readouterr().out)
        assert default_json["step_name"] == "transform"
        assert reader.call_args.kwargs["step_name"] is None
        assert reader.call_args.kwargs["step_number"] is None
        assert reader.call_args.kwargs["step_run_id"] is None

        # default (no step selector) in human mode explicitly names the selected step
        rc = main(["reuse", "run-2", "--delta-root", str(tmp_path)])
        assert rc == 0
        default_human = capsys.readouterr().out
        assert "Showing latest step by default: step 1 (transform)" in default_human
        assert "--step" in default_human
        assert '"params.scale_factor"' in default_human

    def test_reuse_rejects_conflicting_step_flags(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        rc = main(
            [
                "reuse",
                "run-2",
                "--delta-root",
                str(tmp_path),
                "--step",
                "transform",
                "--step-name",
                "other",
                "--json",
            ]
        )
        assert rc == 1
        envelope = json.loads(capsys.readouterr().out)
        assert envelope["code"] == "param_type_mismatch"

    def test_reuse_unknown_step_emits_envelope(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _seed_steps(tmp_path, ["run-a"])
        rc = main(
            [
                "reuse",
                "run-a",
                "--delta-root",
                str(tmp_path),
                "--step-name",
                "missing",
                "--json",
            ]
        )
        assert rc == 1
        envelope = json.loads(capsys.readouterr().out)
        assert envelope["code"] == "outcome_selection_invalid"


class TestStatus:
    """artisan status compact human table and regularized JSON."""

    def test_human_table_omits_false_ownership_and_formats_flags(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from artisan.orchestration.run_status import RunStatus, RunStepStatus
        from artisan.schemas.orchestration.step_lifecycle import (
            CancellationStatus,
            StepStatus,
        )

        status_model = RunStatus(
            pipeline_run_id="run-123",
            run_name="my-pipeline",
            status=StepStatus.SUCCEEDED,
            has_failures=True,
            step_count=4,
            started_at="2027-01-01T00:00:00+00:00",
            ended_at="2027-01-01T00:05:00+00:00",
            steps=[
                RunStepStatus(
                    step_number=0,
                    step_name="gen",
                    status=StepStatus.SUCCEEDED,
                    produced="3 csv",
                    duration="1.2s",
                    total_units=1,
                    accepted_units=1,
                    ownership_resolved=False,
                ),
                RunStepStatus(
                    step_number=1,
                    step_name="skip_me",
                    status=StepStatus.SKIPPED,
                    skip_reason="empty_inputs",
                    produced="-",
                    duration="0.0s",
                ),
                RunStepStatus(
                    step_number=2,
                    step_name="cancel_with_units",
                    status=StepStatus.FAILED,
                    cancellation_status=CancellationStatus.UNKNOWN,
                    ownership_resolved=True,
                    produced="-",
                    duration="2.0s",
                    total_units=2,
                    accepted_units=0,
                    failed_units=2,
                ),
                RunStepStatus(
                    step_number=3,
                    step_name="cancel_no_units",
                    status=StepStatus.CANCELLED,
                    cancellation_status=CancellationStatus.UNKNOWN,
                    ownership_resolved=True,
                    produced="-",
                    duration="0.1s",
                ),
            ],
        )
        import importlib

        run_status_mod = importlib.import_module("artisan.orchestration.run_status")
        monkeypatch.setattr(
            run_status_mod,
            "run_status",
            MagicMock(return_value=status_model),
        )

        rc = main(["status", "--delta-root", str(tmp_path), "--run", "run-123"])
        assert rc == 0
        out = capsys.readouterr().out
        assert "Run: run-123 (my-pipeline)" in out
        assert "Status: succeeded [has failures]" in out
        assert "ownership_resolved" not in out
        assert "skipped (empty_inputs)" in out
        assert "Use --json or Python run_status()" in out

        # cancel_with_units: progress has "(2 failed, resolved)", status must NOT duplicate "resolved"
        line_with_units = next(
            line for line in out.splitlines() if "cancel_with_units" in line
        )
        assert "[cancel:unknown]" in line_with_units
        assert line_with_units.count("resolved") == 1

        # cancel_no_units: progress is "-", status carries "[cancel:unknown, resolved]"
        line_no_units = next(
            line for line in out.splitlines() if "cancel_no_units" in line
        )
        assert "[cancel:unknown, resolved]" in line_no_units
        assert line_no_units.count("resolved") == 1

        # JSON output uses regularized fields
        rc_json = main(
            ["status", "--delta-root", str(tmp_path), "--run", "run-123", "--json"]
        )
        assert rc_json == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["run_name"] == "my-pipeline"
        assert payload["status"] == "succeeded"
        assert payload["has_failures"] is True
        assert payload["steps"][0]["step_name"] == "gen"
        assert "last_status" not in payload
        assert "name" not in payload["steps"][0]

    def test_human_table_omits_run_name_when_none(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from artisan.orchestration.run_status import RunStatus
        from artisan.schemas.orchestration.step_lifecycle import StepStatus

        status_model = RunStatus(
            pipeline_run_id="replay-run",
            run_name=None,
            status=StepStatus.SUCCEEDED,
            has_failures=False,
            step_count=0,
            started_at="2027-01-01T00:00:00+00:00",
            ended_at=None,
            steps=[],
        )
        import importlib

        run_status_mod = importlib.import_module("artisan.orchestration.run_status")
        monkeypatch.setattr(
            run_status_mod,
            "run_status",
            MagicMock(return_value=status_model),
        )
        rc = main(["status", "--delta-root", str(tmp_path), "--run", "replay-run"])
        assert rc == 0
        out = capsys.readouterr().out
        assert out.splitlines()[0] == "Run: replay-run"
        assert "[has failures]" not in out
        assert "Ended: running" in out


class TestExecutionInspect:
    """artisan execution inspect <exec_id>."""

    def test_inspect_with_diagnostics_commands_tool_output_and_callbacks(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        from datetime import UTC, datetime

        from artisan.execution.recording.delivery_diagnostics import (
            publish_delivery_diagnostics,
        )
        from artisan.schemas.execution.assignment import (
            AssignmentAttempt,
            AssignmentIdentity,
            DeliveryIdentity,
        )
        from artisan.schemas.execution.command_record import (
            CommandEnvironment,
            CommandRecord,
            CommandRecording,
        )
        from artisan.schemas.execution.delivery_diagnostics import (
            CallbackDiagnostic,
            DeliveryDiagnostics,
            ExecutionResourcesObservation,
            InvocationDiagnostic,
        )
        from artisan.schemas.execution.gpu import ObservedGPUHost

        delta_root = tmp_path / "delta"
        step_run_id, exec_id = commit_inspection_attempt(delta_root)
        assert exec_id is not None
        from artisan.storage.io.retained_store import open_configured_store

        long_output = "\n".join(f"tool-line-{i:03d} " + ("x" * 120) for i in range(60))
        diag = DeliveryDiagnostics(
            delivery=DeliveryIdentity(
                attempt=AssignmentAttempt(
                    assignment=AssignmentIdentity(
                        step_run_id=step_run_id, unit_index=0
                    ),
                    attempt=0,
                    generation=0,
                    recipe_digest="a" * 32,
                    input_context_digest="b" * 32,
                    software_digest="c" * 64,
                ),
                delivery_id=exec_id,
            ),
            timestamp_start=datetime(2027, 1, 1, tzinfo=UTC),
            outcome="success",
            cleanup="closed",
            duration_seconds=1.25,
            invocations=(
                InvocationDiagnostic(
                    invocation_id="inv-1",
                    call_path=(),
                    operation_name="test_op",
                    operation_version="1.0.0",
                    succeeded=True,
                    cleanup="closed",
                    duration_seconds=1.2,
                    timings={"execute": 1.2},
                    command_recording=CommandRecording(
                        status="complete",
                        commands=[
                            CommandRecord(
                                invocation=0,
                                sequence=0,
                                location="local",
                                requested_argv=["echo", "hello"],
                                argv=["/bin/echo", "hello"],
                                cwd="/work",
                                tool=None,
                                environment=CommandEnvironment(
                                    type="pixi",
                                    identity={
                                        "pixi_environment": "tool-env",
                                        "manifest_path": "/proj/pixi.toml",
                                    },
                                    variable_names=["PATH"],
                                ),
                                outcome="succeeded",
                                returncode=0,
                                redacted_fields=[],
                                required_environment=[],
                                launch_seconds=0.05,
                            )
                        ],
                        missing_invocations=[],
                        omitted_commands=0,
                        omitted_missing_invocations=0,
                        unavailable_reason=None,
                    ),
                    tool_output=long_output,
                    phase=None,
                    error=None,
                ),
            ),
            omitted_invocations=0,
            phase=None,
            call_path=(),
            error=None,
            gpu_host=ObservedGPUHost(
                device_count=1,
                driver_version="550.54",
                device_models=("L4",),
            ),
            execution_resources=ExecutionResourcesObservation(
                provider="modal",
                milli_cpu=2000,
                memory_mb=4096,
                gpu_count=1,
                gpu_type="L4",
                timeout_seconds=600,
                image_id="im-abc123",
            ),
            callbacks=(
                CallbackDiagnostic(
                    call_id="cb-1",
                    selection_key="scorer",
                    operation_name="score_op",
                    operation_version="0.1.0",
                    succeeded=True,
                    duration_seconds=0.3,
                ),
            ),
        )
        committer = open_configured_store(str(delta_root))
        publish_delivery_diagnostics(
            diag, delta_root=committer.delta_root, fs=committer.fs
        )

        # JSON mode emits complete untruncated payload
        rc = main(
            ["execution", "inspect", exec_id, "--delta-root", str(delta_root), "--json"]
        )
        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["execution_run_id"] == exec_id
        assert payload["diagnostics_status"] == "complete"
        assert payload["outcome"] == "success"
        assert payload["cleanup"] == "closed"
        assert payload["gpu_host"]["device_models"] == ["L4"]
        assert payload["execution_resources"]["image_id"] == "im-abc123"
        assert len(payload["invocations"]) == 1
        assert payload["invocations"][0]["tool_output"] == long_output
        assert payload["invocations"][0]["commands"]["commands"][0][
            "requested_argv"
        ] == [
            "echo",
            "hello",
        ]
        assert len(payload["callbacks"]) == 1
        assert payload["callbacks"][0]["selection_key"] == "scorer"

        # Human mode tail-bounds tool_output and shows commands/callbacks/footer
        rc_human = main(
            ["execution", "inspect", exec_id, "--delta-root", str(delta_root)]
        )
        assert rc_human == 0
        human = capsys.readouterr().out
        assert f"Execution:   {exec_id}" in human
        assert "echo hello" in human
        assert "pixi_environment=tool-env" in human
        assert "tool-line-059" in human
        assert "tool-line-000" not in human
        assert "omitted; use --json for full output" in human
        assert "[scorer] score_op" in human
        assert "inspect_delivery_diagnostics()" in human

    def test_inspect_without_diagnostics_falls_back_cleanly(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        delta_root = tmp_path / "delta"
        _, exec_id = commit_inspection_attempt(delta_root)
        assert exec_id is not None

        rc = main(
            ["execution", "inspect", exec_id, "--delta-root", str(delta_root), "--json"]
        )
        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["execution_run_id"] == exec_id
        assert payload["status"] == "succeeded"
        assert payload["diagnostics_status"] == "unavailable"
        assert payload["outcome"] is None
        assert payload["cleanup"] is None
        assert payload["timestamp_start"] is None
        assert payload["gpu_host"] is None
        assert payload["execution_resources"] is None
        assert payload["omitted_invocations"] is None
        assert payload["invocations"] == []
        assert payload["callbacks"] == []

        rc_human = main(
            ["execution", "inspect", exec_id, "--delta-root", str(delta_root)]
        )
        assert rc_human == 0
        human = capsys.readouterr().out
        assert "Diagnostics: unavailable" in human
        assert "Invocations: unavailable" in human
        assert "Callbacks: none" in human

    @pytest.mark.parametrize("bad_id", ["", "   ", "0" * 32])
    def test_inspect_empty_or_unknown_id_fails_fast(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], bad_id: str
    ) -> None:
        delta_root = tmp_path / "delta"
        _seed_steps(delta_root, [])

        rc = main(
            ["execution", "inspect", bad_id, "--delta-root", str(delta_root), "--json"]
        )
        assert rc == 1
        envelope = json.loads(capsys.readouterr().out)
        assert envelope["code"] == "outcome_selection_invalid"
        assert envelope["field"] == "execution_run_id"
        if bad_id.strip():
            assert "artisan failures" in envelope["hint"]
            assert "inspect_executions()" in envelope["hint"]
