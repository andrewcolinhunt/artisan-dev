"""Tests for new bounded inspection capabilities, step/role selectors, and diagnostics."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pytest
from fixtures.inspection_curator import commit_curator_record
from fixtures.outcome_store import append_metric_attempt
from fixtures.retained_inspection import commit_inspection_attempt

from artisan.errors import ArtisanError, ErrorCode, OutcomeSelectionError
from artisan.execution.recording.delivery_diagnostics import (
    _path as delivery_diagnostics_path,
)
from artisan.inspection import inspect_evidence
from artisan.operations.examples import (
    DataGenerator,
    DataTransformer,
    MetricCalculator,
)
from artisan.orchestration import PipelineManager, StepStatus
from artisan.schemas import (
    ArrayArtifact,
    ArrayAxis,
    CSVArtifact,
    ExecutionConfigArtifact,
    FileRefArtifact,
    MetricArtifact,
)
from artisan.schemas.execution.command_record import CommandRecording
from artisan.schemas.execution.delivery_diagnostics import (
    DeliveryDiagnostics,
    ExecutionResourcesObservation,
)
from artisan.schemas.execution.gpu import ObservedGPUHost
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest
from artisan.utils.log_paths import failure_log_relative_path, worker_log_path
from artisan.visualization import (
    assess_outcomes,
    inspect_delivery_diagnostics,
    read_metric_schema,
)
from artisan.visualization.outcomes import (
    AssessmentCheck,
    AssessmentSpec,
    OutcomeSelection,
)


def test_inspect_metrics_auto_role_schema_values_and_precision(tmp_path: Path) -> None:
    root = tmp_path / "delta"
    exact_low = 0.123456789
    exact_high = 0.987654321
    metrics = [
        MetricArtifact.draft(
            {
                "score": exact_low,
                "nested": {"rmsd": 1.25, "rank": 1},
                "passed": True,
                "label": "a",
            },
            "case-0.json",
            0,
            metadata={"case": "c0", "batch": 1},
        ).finalize(),
        MetricArtifact.draft(
            {
                "score": exact_high,
                "nested": {"rmsd": 2.75, "rank": 2},
                "passed": False,
                "note": None,
            },
            "case-1.json",
            0,
            metadata={"case": "c1"},
        ).finalize(),
    ]
    selection = append_metric_attempt(root, metrics, pipeline_run_id="run-metrics")

    # Role omitted -> auto-selects the unique metric role and echoes it.
    schema_resp = inspect_evidence(
        "inspect_metrics",
        {
            "pipeline_run_id": "run-metrics",
            "step_name": selection.step_name,
            "view": "schema",
        },
        delta_root=str(root),
    )
    assert schema_resp.selection.role == selection.role
    assert schema_resp.observation_count == 2
    assert schema_resp.metadata_keys_present == ["batch", "case"]
    by_path = {tuple(field.path): field for field in schema_resp.metric_fields}
    assert by_path[("score",)].min == exact_low
    assert by_path[("score",)].max == exact_high
    assert by_path[("score",)].value_types == ["number"]
    assert by_path[("nested", "rmsd")].min == 1.25
    assert by_path[("nested", "rmsd")].max == 2.75
    assert by_path[("nested", "rank")].value_types == ["integer"]
    assert by_path[("passed",)].value_types == ["boolean"]
    assert by_path[("note",)].value_types == ["null"]
    assert by_path[("note",)].observed_count == 1

    # Python read_metric_schema matches identically and feeds into assess_outcomes.
    py_schema = read_metric_schema(
        str(root), "run-metrics", step_name=selection.step_name
    )
    assert py_schema.metric_fields == schema_resp.metric_fields
    assert py_schema.selection.role == selection.role
    assessed = assess_outcomes(
        str(root),
        OutcomeSelection(
            pipeline_run_id="run-metrics",
            step_name=selection.step_name,
            role=py_schema.selection.role,
        ),
        AssessmentSpec(
            label="discovered",
            checks=[
                AssessmentCheck(
                    check_id="rmsd",
                    metric_path=["nested", "rmsd"],
                    operator="le",
                    threshold=3.0,
                )
            ],
        ),
    )
    assert assessed.assessment_status == "pass"

    # view="values" preserves exact unrounded precision and pages via follow_up.
    page1 = inspect_evidence(
        "inspect_metrics",
        {
            "pipeline_run_id": "run-metrics",
            "step_name": selection.step_name,
            "view": "values",
            "metric_paths": [["score"], ["nested", "rmsd"]],
            "metadata_keys": ["case"],
            "limit": 1,
        },
        delta_root=str(root),
    )
    assert page1.returned_items == 1
    assert page1.has_more is True
    assert page1.follow_up is not None
    assert page1.follow_up.arguments["step_run_id"] == selection.step_run_id
    page2 = inspect_evidence(
        "inspect_metrics",
        page1.follow_up.arguments,
        delta_root=str(root),
    )
    all_items = page1.items + page2.items
    scores = {item.values["score"] for item in all_items}
    assert scores == {exact_low, exact_high}
    assert all(set(item.values) == {"score", "nested"} for item in all_items)
    assert {item.metadata["case"] for item in all_items} == {"c0", "c1"}


def test_inspect_metrics_multi_role_fails_fast_and_oversized_item_errors(
    tmp_path: Path,
) -> None:
    root = tmp_path / "delta"
    m1 = MetricArtifact.draft({"a": 1.0}, "a.json", 0).finalize()
    m2 = MetricArtifact.draft({"b": 2.0}, "b.json", 0).finalize()
    commit_inspection_attempt(
        root,
        run_id="multi-role",
        number=0,
        name="score",
        outputs={"metrics_a": [m1], "metrics_b": [m2]},
        output_types={"metrics_a": "metric", "metrics_b": "metric"},
    )
    with pytest.raises(OutcomeSelectionError) as caught:
        inspect_evidence(
            "inspect_metrics",
            {"pipeline_run_id": "multi-role", "step_name": "score"},
            delta_root=str(root),
        )
    assert caught.value.code == ErrorCode.OUTCOME_SELECTION_INVALID
    assert "metrics_a" in str(caught.value)
    assert "metrics_b" in str(caught.value)

    # Explicit role succeeds cleanly.
    selected = inspect_evidence(
        "inspect_metrics",
        {"pipeline_run_id": "multi-role", "step_name": "score", "role": "metrics_b"},
        delta_root=str(root),
    )
    assert selected.selection.role == "metrics_b"
    assert [f.path for f in selected.metric_fields] == [["b"]]

    # Oversized metric item is rejected with EVIDENCE_ITEM_TOO_LARGE, never clipped.
    huge = MetricArtifact.draft({"blob": "x" * 60_000}, "huge.json", 1).finalize()
    commit_inspection_attempt(
        root,
        run_id="multi-role",
        number=1,
        name="huge_step",
        outputs={"metrics": [huge]},
        output_types={"metrics": "metric"},
    )
    with pytest.raises(ArtisanError) as oversize:
        inspect_evidence(
            "inspect_metrics",
            {
                "pipeline_run_id": "multi-role",
                "step_name": "huge_step",
                "view": "values",
            },
            delta_root=str(root),
        )
    assert oversize.value.code == ErrorCode.EVIDENCE_ITEM_TOO_LARGE


def test_inspect_artifact_and_inspect_arrays_across_types(tmp_path: Path) -> None:
    root = tmp_path / "delta"
    csv_art = CSVArtifact.draft(
        b"id,val\n1,10.5\n2,20.5\n3,30.5\n", "data.csv", 0, metadata={"src": "sim"}
    ).finalize()
    metric_art = MetricArtifact.draft(
        {"prec": 0.123456789}, "m.json", 0, metadata={"case": "x"}
    ).finalize()
    cfg_art = ExecutionConfigArtifact.draft(
        {"input_csv": {"$artifact": csv_art.artifact_id}, "lr": 0.01},
        "cfg.json",
        0,
        metadata={"kind": "pred"},
    ).finalize()
    arr_art = ArrayArtifact.draft_dense(
        array_name="plddt",
        values=np.array([91.5, 88.0, 95.2], dtype=np.float32),
        axes=(ArrayAxis(entity_type="residue", length=3),),
        original_name="pred_plddt",
        step_number=0,
        units="percent",
        metadata={"model": "demo"},
    ).finalize()
    raw_bytes = b"\x00\x01\x02binary"
    raw_file = tmp_path / "secret_dir" / "payload.bin"
    raw_file.parent.mkdir()
    raw_file.write_bytes(raw_bytes)
    file_art = FileRefArtifact.draft(
        path=str(raw_file),
        content_hash=compute_content_digest(raw_bytes),
        size_bytes=len(raw_bytes),
        step_number=0,
        original_name="payload.bin",
    ).finalize()

    commit_inspection_attempt(
        root,
        run_id="art-run",
        number=0,
        name="produce",
        outputs={
            "csv": [csv_art],
            "metrics": [metric_art],
            "config": [cfg_art],
            "arrays": [arr_art],
            "files": [file_art],
        },
        output_types={
            "csv": "csv",
            "metrics": "metric",
            "config": "config",
            "arrays": "array",
            "files": "file_ref",
        },
    )

    # Config preserves {"$artifact": ...} markers and lists references.
    cfg_summary = inspect_evidence(
        "inspect_artifact",
        {"artifact_id": cfg_art.artifact_id, "view": "summary"},
        delta_root=str(root),
    )
    assert cfg_summary.summary["artifact_references"] == [csv_art.artifact_id]
    cfg_content = inspect_evidence(
        "inspect_artifact",
        {"artifact_id": cfg_art.artifact_id, "view": "content"},
        delta_root=str(root),
    )
    assert cfg_content.content["input_csv"] == {"$artifact": csv_art.artifact_id}
    assert cfg_content.artifact_references == [csv_art.artifact_id]

    # CSV summary + paged content continuation with row_limit.
    csv_summary = inspect_evidence(
        "inspect_artifact",
        {"artifact_id": csv_art.artifact_id, "view": "summary"},
        delta_root=str(root),
    )
    assert csv_summary.summary["columns"] == ["id", "val"]
    assert csv_summary.summary["row_count"] == 3
    csv_p1 = inspect_evidence(
        "inspect_artifact",
        {"artifact_id": csv_art.artifact_id, "view": "content", "row_limit": 2},
        delta_root=str(root),
    )
    assert csv_p1.returned_items == 2
    assert csv_p1.has_more is True
    assert csv_p1.follow_up is not None
    assert csv_p1.follow_up.arguments["row_limit"] == 2
    csv_p2 = inspect_evidence(
        "inspect_artifact",
        csv_p1.follow_up.arguments,
        delta_root=str(root),
    )
    assert [row["id"] for row in csv_p1.items + csv_p2.items] == [1, 2, 3]

    # Array summary exposes descriptors without reading payload; content rejected with CHECK_INPUT.
    arr_summary = inspect_evidence(
        "inspect_artifact",
        {
            "artifact_id": arr_art.artifact_id,
            "view": "summary",
            "metadata_keys": ["model"],
        },
        delta_root=str(root),
    )
    assert arr_summary.content_available_inline is False
    assert arr_summary.summary["array_name"] == "plddt"
    assert arr_summary.summary["shape"] == [3]
    assert arr_summary.summary["units"] == "percent"
    assert arr_summary.metadata == {"model": "demo"}
    with pytest.raises(ArtisanError) as arr_err:
        inspect_evidence(
            "inspect_artifact",
            {"artifact_id": arr_art.artifact_id, "view": "content"},
            delta_root=str(root),
        )
    assert arr_err.value.code == ErrorCode.PARAM_TYPE_MISMATCH
    assert arr_err.value.envelope.recovery_hint == "CHECK_INPUT"

    # FileRef summary never leaks host paths; content rejected with CHECK_INPUT.
    file_summary = inspect_evidence(
        "inspect_artifact",
        {"artifact_id": file_art.artifact_id, "view": "summary"},
        delta_root=str(root),
    )
    assert file_summary.summary["size_bytes"] == 9
    assert "secret_dir" not in file_summary.model_dump_json()
    with pytest.raises(ArtisanError) as file_err:
        inspect_evidence(
            "inspect_artifact",
            {"artifact_id": file_art.artifact_id, "view": "content"},
            delta_root=str(root),
        )
    assert file_err.value.envelope.recovery_hint == "CHECK_INPUT"

    # inspect_arrays lists descriptors with step and array_name filtering.
    arrays = inspect_evidence(
        "inspect_arrays",
        {
            "pipeline_run_id": "art-run",
            "step_name": "produce",
            "array_name": "plddt",
        },
        delta_root=str(root),
    )
    assert arrays.total_items == 1
    assert arrays.items[0].artifact_id == arr_art.artifact_id
    assert arrays.items[0].axis_types == ["residue"]


def test_step_result_roles_and_step_attempt_targeting(tmp_path: Path) -> None:
    root = tmp_path / "delta"
    shared = MetricArtifact.draft({"v": 1}, "shared.json", 1).finalize()
    other = MetricArtifact.draft({"v": 2}, "other.json", 3).finalize()

    attempt_1a_id = "1" * 32
    attempt_1b_id = "2" * 32
    attempt_3_id = "3" * 32

    # Step 1 (historical attempt 1a) and Step 1 (retry 1b), plus Step 3 with same name.
    commit_inspection_attempt(
        root,
        run_id="run-hist",
        number=1,
        name="score",
        step_run_id=attempt_1a_id,
        outputs={"primary": [shared], "alias": [shared]},
        output_types={"primary": "metric", "alias": "metric"},
    )
    commit_inspection_attempt(
        root,
        run_id="run-hist",
        number=1,
        name="score",
        step_run_id=attempt_1b_id,
        outputs={"primary": [shared]},
        output_types={"primary": "metric"},
    )
    commit_inspection_attempt(
        root,
        run_id="run-hist",
        number=3,
        name="score",
        step_run_id=attempt_3_id,
        outputs={"primary": [other]},
        output_types={"primary": "metric"},
    )

    # Name alone selects highest current position (3).
    highest = inspect_evidence(
        "get_step_result",
        {"pipeline_run_id": "run-hist", "step_name": "score"},
        delta_root=str(root),
    )
    assert highest.step_number == 3
    assert highest.step_run_id == attempt_3_id
    assert highest.available_roles == ["primary"]
    assert [(i.role, i.artifact_id) for i in highest.items] == [
        ("primary", other.artifact_id)
    ]

    # step_number=1 selects current attempt at position 1 (1b).
    pos1 = inspect_evidence(
        "get_step_result",
        {"pipeline_run_id": "run-hist", "step_name": "score", "step_number": 1},
        delta_root=str(root),
    )
    assert pos1.step_run_id == attempt_1b_id
    assert pos1.step_number == 1

    # Explicit historical step_run_id=1a keeps both distinct roles for the same artifact_id!
    hist = inspect_evidence(
        "get_step_result",
        {"pipeline_run_id": "run-hist", "step_run_id": attempt_1a_id},
        delta_root=str(root),
    )
    assert hist.step_number == 1
    assert hist.available_roles == ["alias", "primary"]
    assert [(i.role, i.artifact_id) for i in hist.items] == [
        ("alias", shared.artifact_id),
        ("primary", shared.artifact_id),
    ]

    # Role filter narrows cleanly.
    only_alias = inspect_evidence(
        "get_step_result",
        {
            "pipeline_run_id": "run-hist",
            "step_run_id": attempt_1a_id,
            "role": "alias",
        },
        delta_root=str(root),
    )
    assert [(i.role, i.artifact_id) for i in only_alias.items] == [
        ("alias", shared.artifact_id)
    ]

    # Mismatched step_run_id vs step_number fails fast.
    with pytest.raises(OutcomeSelectionError):
        inspect_evidence(
            "get_step_result",
            {
                "pipeline_run_id": "run-hist",
                "step_number": 3,
                "step_run_id": attempt_1a_id,
            },
            delta_root=str(root),
        )

    # get_step_logs targets explicit step_number for repeated step names.
    for number, label in ((2, "earlier-failure"), (4, "later-failure")):
        ts = datetime(2025, 1, number, tzinfo=UTC)
        exec_id = commit_curator_record(
            root, run_id="run-logs", number=number, name="check", timestamp=ts
        )
        log = tmp_path / "logs" / "failures" / failure_log_relative_path(exec_id, ts)
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text(f"{label}\n", encoding="utf-8")

    earlier = inspect_evidence(
        "get_step_logs",
        {"pipeline_run_id": "run-logs", "step_name": "check", "step_number": 2},
        delta_root=str(root),
    )
    assert earlier.step_number == 2
    assert earlier.lines == ["earlier-failure"]


def test_run_timings_and_execution_diagnostics_end_to_end(tmp_path: Path) -> None:
    delta = tmp_path / "runs" / "delta"
    with PipelineManager.create(
        name="diag-e2e",
        delta_root=str(delta),
        staging_root=str(tmp_path / "runs" / "staging"),
        working_root=str(tmp_path / "runs" / "working"),
    ) as pipeline:
        gen = pipeline.run(
            DataGenerator, name="generate", params={"count": 2, "seed": 7}
        )
        transformed = pipeline.run(
            DataTransformer,
            name="transform",
            inputs={"dataset": gen.output("datasets")},
            params={"scale_factor": 2.0, "noise_amplitude": 0.0, "seed": 7},
        )
        scored = pipeline.run(
            MetricCalculator,
            name="metrics",
            inputs={"dataset": transformed.output("dataset")},
        )
        run_id = pipeline.config.pipeline_run_id
    assert gen.status is StepStatus.SUCCEEDED
    assert transformed.status is StepStatus.SUCCEEDED
    assert scored.status is StepStatus.SUCCEEDED

    # Steps and execution_stats views work cleanly.
    steps_resp = inspect_evidence(
        "get_run_timings",
        {"pipeline_run_id": run_id, "view": "steps"},
        delta_root=str(delta),
    )
    assert [row.step_name for row in steps_resp.items] == [
        "generate",
        "transform",
        "metrics",
    ]

    stats_resp = inspect_evidence(
        "get_run_timings",
        {
            "pipeline_run_id": run_id,
            "view": "execution_stats",
            "step_name": "transform",
        },
        delta_root=str(delta),
    )
    assert stats_resp.total_items >= 1

    # Executions view exposes succeeded outer execution_run_ids.
    execs_resp = inspect_evidence(
        "get_run_timings",
        {
            "pipeline_run_id": run_id,
            "view": "executions",
            "step_name": "transform",
        },
        delta_root=str(delta),
    )
    assert execs_resp.total_items >= 1
    exec_row = execs_resp.items[0]
    assert exec_row.outcome == "success"
    assert exec_row.diagnostics_status == "complete"
    exec_id = exec_row.execution_run_id

    # Public Python inspect_delivery_diagnostics returns validated DeliveryDiagnostics.
    diag = inspect_delivery_diagnostics(str(delta), exec_id)
    assert diag is not None
    assert diag.outcome == "success"

    # Enrich DeliveryDiagnostics with command recording, gpu_host,
    # execution_resources, and tool_output, and write a provider worker log
    # to exercise all 4 views completely.
    recorded_command = CommandRecording.model_validate(
        {
            "status": "complete",
            "missing_invocations": [],
            "omitted_commands": 0,
            "omitted_missing_invocations": 0,
            "unavailable_reason": None,
            "commands": [
                {
                    "invocation": 0,
                    "sequence": 0,
                    "location": "local",
                    "requested_argv": ["python", "-m", "transform"],
                    "argv": ["python", "-m", "transform"],
                    "cwd": "/work",
                    "tool": None,
                    "environment": {
                        "type": "native",
                        "identity": {},
                        "variable_names": [],
                    },
                    "outcome": "succeeded",
                    "returncode": 0,
                    "redacted_fields": [],
                    "required_environment": [],
                    "launch_seconds": 0.1,
                }
            ],
        }
    )
    enriched = DeliveryDiagnostics.model_validate(
        {
            **diag.model_dump(mode="python"),
            "gpu_host": ObservedGPUHost(
                device_count=1,
                driver_version="550.54.15",
                device_models=("NVIDIA A100-SXM4-80GB",),
                libcuda_sha256="a" * 64,
                nvidia_smi_sha256="b" * 64,
                ptxjit_sha256="c" * 64,
                shell_sha256="d" * 64,
            ),
            "execution_resources": ExecutionResourcesObservation(
                provider="modal",
                milli_cpu=4000,
                memory_mb=16384,
                gpu_count=1,
                gpu_type="A100-80GB",
                timeout_seconds=600,
                image_id="im-0123456789abcdef",
            ),
            "invocations": tuple(
                inv.model_copy(
                    update={
                        "command_recording": recorded_command,
                        "tool_output": "step ok\nline 2\n",
                    }
                )
                for inv in diag.invocations
            ),
        }
    )
    diag_file = Path(delivery_diagnostics_path(str(delta), diag.delivery))
    diag_file.write_bytes(canonical_json_bytes(enriched.model_dump(mode="json")))
    wlog = Path(worker_log_path(str(delta), exec_id))
    wlog.parent.mkdir(parents=True, exist_ok=True)
    wlog.write_text("worker boot\nworker done\n", encoding="utf-8")

    # Summary exposes gpu_host and execution_resources without raw tool_output text.
    summary = inspect_evidence(
        "get_execution_diagnostics",
        {"execution_run_id": exec_id, "view": "summary"},
        delta_root=str(delta),
    )
    assert summary.diagnostics_status == "complete"
    assert summary.gpu_host is not None
    assert summary.gpu_host.device_models == ("NVIDIA A100-SXM4-80GB",)
    assert summary.execution_resources is not None
    assert summary.execution_resources.gpu_type == "A100-80GB"
    assert summary.worker_log_available is True
    assert summary.invocations[0].has_tool_output is True
    assert "step ok" not in summary.model_dump_json()

    # Commands view returns validated ExecutionCommands.
    cmds = inspect_evidence(
        "get_execution_diagnostics",
        {"execution_run_id": exec_id, "view": "commands"},
        delta_root=str(delta),
    )
    assert cmds.status == "complete"
    assert cmds.total_items >= 1

    # tool_output and worker_log views return bounded tail excerpts.
    tout = inspect_evidence(
        "get_execution_diagnostics",
        {"execution_run_id": exec_id, "view": "tool_output", "tail_lines": 1},
        delta_root=str(delta),
    )
    assert tout.available is True
    assert tout.lines == ["line 2"]
    assert tout.truncated is True

    wlog_resp = inspect_evidence(
        "get_execution_diagnostics",
        {"execution_run_id": exec_id, "view": "worker_log", "tail_lines": 10},
        delta_root=str(delta),
    )
    assert wlog_resp.available is True
    assert wlog_resp.lines == ["worker boot", "worker done"]

    # Deleting optional diagnostics keeps membership intact with diagnostics_status="unavailable".
    diag_file.unlink()
    assert inspect_delivery_diagnostics(str(delta), exec_id) is None
    after_execs = inspect_evidence(
        "get_run_timings",
        {
            "pipeline_run_id": run_id,
            "view": "executions",
            "step_name": "transform",
        },
        delta_root=str(delta),
    )
    assert after_execs.items[0].execution_run_id == exec_id
    assert after_execs.items[0].diagnostics_status == "unavailable"
    after_summary = inspect_evidence(
        "get_execution_diagnostics",
        {"execution_run_id": exec_id, "view": "summary"},
        delta_root=str(delta),
    )
    assert after_summary.diagnostics_status == "unavailable"
