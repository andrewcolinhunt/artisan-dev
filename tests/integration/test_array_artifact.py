"""Retained-store v1 integration tests for ArrayArtifact with spawned workers."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

pytestmark = pytest.mark.integration

APP_NAME = "integration_array_application"

APP_SOURCE = '''
from __future__ import annotations

import json
import os
from enum import StrEnum
from typing import Any, ClassVar

import polars as pl
import pyarrow.ipc as ipc
from pydantic import Field

from artisan.operations.base import OperationDefinition
from artisan.schemas import (
    ArrayArtifact,
    ArrayAxis,
    ArtifactResult,
    ArtifactTypeDef,
    InputSpec,
    MetricArtifact,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
    resolve_array_references,
)
from artisan.schemas.specs.input_models import ExecuteInput


class SubArrayArtifact(ArrayArtifact):
    """Domain-style ArrayArtifact subclass with its own Delta table."""

    artifact_type: str = Field(default="sub_array", frozen=True)


class SubArrayTypeDef(ArtifactTypeDef):
    key = "sub_array"
    table_path = "artifacts/sub_arrays"
    model = SubArrayArtifact
    required_references = staticmethod(resolve_array_references)


class MakeSubjects(OperationDefinition):
    class OutputRole(StrEnum):
        subject_a = "subject_a"
        subject_b = "subject_b"

    name = "array_make_subjects"
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.subject_a: OutputSpec(
            artifact_type="metric", derives_from={"inputs": []}
        ),
        OutputRole.subject_b: OutputSpec(
            artifact_type="metric", derives_from={"inputs": []}
        ),
    }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {"pid": os.getpid()}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        res = ArtifactResult()
        res.add_artifact(
            "subject_a",
            MetricArtifact.draft({"kind": "a", "len": 3}, "subj_a.json"),
            sources={},
        )
        res.add_artifact(
            "subject_b",
            MetricArtifact.draft({"kind": "b", "len": 2}, "subj_b.json"),
            sources={},
        )
        return res


class ProduceArrays(OperationDefinition):
    class InputRole(StrEnum):
        subject_a = "subject_a"
        subject_b = "subject_b"

    class OutputRole(StrEnum):
        unbound = "unbound"
        single_cat = "single_cat"
        self_pair = "self_pair"
        multi_sparse = "multi_sparse"
        sub_array = "sub_array"

    name = "array_produce_arrays"
    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.subject_a: InputSpec(artifact_type="metric", materialize=False),
        InputRole.subject_b: InputSpec(artifact_type="metric", materialize=False),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.unbound: OutputSpec(
            artifact_type="array", derives_from={"inputs": []}
        ),
        OutputRole.single_cat: OutputSpec(
            artifact_type="array", derives_from={"inputs": ["subject_a"]}
        ),
        OutputRole.self_pair: OutputSpec(
            artifact_type="array", derives_from={"inputs": ["subject_a"]}
        ),
        OutputRole.multi_sparse: OutputSpec(
            artifact_type="array", derives_from={"inputs": ["subject_a", "subject_b"]}
        ),
        OutputRole.sub_array: OutputSpec(
            artifact_type="sub_array", derives_from={"inputs": ["subject_a"]}
        ),
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {"worker_pid": os.getpid()}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        sa = inputs.ref("subject_a", index=0)
        sb = inputs.ref("subject_b", index=0)
        pid = int(inputs.memory_outputs["worker_pid"][0])

        res = ArtifactResult()
        res.add_artifact(
            "unbound",
            ArrayArtifact.draft_dense(
                "unbound_scores",
                [1.0, 2.0],
                [ArrayAxis(entity_type="residue", length=2, coords={"idx": [1, 2]})],
                dtype="float32",
                original_name="unbound.arrow",
                metadata={"worker_pid": pid},
            ),
            sources={},
        )
        res.add_artifact(
            "single_cat",
            ArrayArtifact.draft_dense(
                "dssp",
                ["helix", None, "loop"],
                [
                    ArrayAxis(
                        entity_type="residue",
                        length=3,
                        subject_id=sa.artifact_id,
                        coords={"resnum": [10, 11, 12]},
                    )
                ],
                dtype="category",
                categories=["helix", "sheet", "loop"],
                missing_semantics="unevaluated",
                original_name="dssp.arrow",
            ),
            sources={"subject_a": [sa]},
        )
        res.add_artifact(
            "self_pair",
            ArrayArtifact.draft_dense(
                "pae",
                [[0.0, 1.5, 2.0], [1.5, 0.0, 3.0], [2.0, 3.0, 0.0]],
                [
                    ArrayAxis(entity_type="residue", length=3, subject_id=sa.artifact_id),
                    ArrayAxis(entity_type="residue", length=3, subject_id=sa.artifact_id),
                ],
                dtype="float32",
                units="angstrom",
                symmetry="unordered",
                original_name="pae.arrow",
            ),
            sources={"subject_a": [sa]},
        )
        res.add_artifact(
            "multi_sparse",
            ArrayArtifact.draft_sparse(
                "contacts",
                [(2, 0), (0, 1)],
                [0.9, 0.4],
                [
                    ArrayAxis(
                        entity_type="residue",
                        length=3,
                        name="binder",
                        subject_id=sa.artifact_id,
                    ),
                    ArrayAxis(
                        entity_type="residue",
                        length=2,
                        name="target",
                        subject_id=sb.artifact_id,
                    ),
                ],
                dtype="float32",
                original_name="contacts.arrow",
            ),
            sources={"subject_a": [sa], "subject_b": [sb]},
        )
        res.add_artifact(
            "sub_array",
            SubArrayArtifact.draft_dense(
                "sub_scores",
                [10, 20, 30],
                [ArrayAxis(entity_type="residue", length=3, subject_id=sa.artifact_id)],
                dtype="int32",
                original_name="sub_scores.arrow",
            ),
            sources={"subject_a": [sa]},
        )
        return res


class ConsumeArrays(OperationDefinition):
    class InputRole(StrEnum):
        single_cat = "single_cat"
        self_pair = "self_pair"
        multi_sparse = "multi_sparse"
        sub_array = "sub_array"

    class OutputRole(StrEnum):
        summary = "summary"

    name = "array_consume_arrays"
    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.single_cat: InputSpec(artifact_type="array", materialize=True),
        InputRole.self_pair: InputSpec(artifact_type="array", materialize=False),
        InputRole.multi_sparse: InputSpec(artifact_type="array", materialize=False),
        InputRole.sub_array: InputSpec(artifact_type="sub_array", materialize=False),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.summary: OutputSpec(
            artifact_type="metric",
            derives_from={
                "inputs": ["single_cat", "self_pair", "multi_sparse", "sub_array"]
            },
        )
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        cat_art = inputs.input_artifacts["single_cat"][0]
        pair_art = inputs.input_artifacts["self_pair"][0]
        sparse_art = inputs.input_artifacts["multi_sparse"][0]
        sub_art = inputs.input_artifacts["sub_array"][0]
        assert isinstance(cat_art, ArrayArtifact)
        assert isinstance(pair_art, ArrayArtifact)
        assert isinstance(sparse_art, ArrayArtifact)
        assert isinstance(sub_art, SubArrayArtifact)

        df_cat = cat_art.to_polars()
        assert df_cat.schema["values"] == pl.Enum(["helix", "sheet", "loop"])
        assert cat_art.materialized_path is not None
        assert cat_art.materialized_path.endswith(".arrow")
        with ipc.open_file(cat_art.materialized_path) as reader:
            meta = json.loads(reader.read_all().schema.metadata[b"artisan.array"].decode())
        assert meta["array_name"] == "dssp"
        assert pl.read_ipc(cat_art.materialized_path).height == 3

        idx, vals = sparse_art.to_coo()
        return {
            "cat_dtype": str(df_cat.schema["values"]),
            "pair_sum": float(pair_art.to_numpy().sum()),
            "sparse_nnz": int(len(vals)),
            "sparse_idx": idx.tolist(),
            "sub_sum": int(sub_art.to_numpy().sum()),
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {
            "worker_pid": os.getpid(),
            "cat_dtype": inputs.inputs["cat_dtype"],
            "pair_sum": inputs.inputs["pair_sum"],
            "sparse_nnz": inputs.inputs["sparse_nnz"],
            "sparse_idx": inputs.inputs["sparse_idx"],
            "sub_sum": inputs.inputs["sub_sum"],
        }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        out = inputs.memory_outputs
        res = ArtifactResult()
        res.add_artifact(
            "summary",
            MetricArtifact.draft(
                {
                    "worker_pid": out["worker_pid"][0],
                    "cat_dtype": out["cat_dtype"][0],
                    "pair_sum": out["pair_sum"][0],
                    "sparse_nnz": out["sparse_nnz"][0],
                    "sparse_idx": out["sparse_idx"][0],
                    "sub_sum": out["sub_sum"][0],
                },
                "summary.json",
            ),
            sources={
                "single_cat": [inputs.ref("single_cat", index=0)],
                "self_pair": [inputs.ref("self_pair", index=0)],
                "multi_sparse": [inputs.ref("multi_sparse", index=0)],
                "sub_array": [inputs.ref("sub_array", index=0)],
            },
        )
        return res


class MissingSubjectProducer(OperationDefinition):
    class OutputRole(StrEnum):
        bad = "bad"

    name = "array_missing_subject"
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.bad: OutputSpec(artifact_type="array", derives_from={"inputs": []})
    }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        res = ArtifactResult()
        res.add_artifact(
            "bad",
            ArrayArtifact.draft_dense(
                "bad",
                [1.0, 2.0],
                [ArrayAxis(entity_type="residue", length=2, subject_id="f" * 32)],
                dtype="float32",
                original_name="bad.arrow",
            ),
            sources={},
        )
        return res
'''


def _run_in_app_subprocess(venv_python: Path, script: str) -> str:
    repo = Path(__file__).resolve().parents[2]
    env = {
        **os.environ,
        "PYTHONPATH": str(repo / "tests"),
        "POLARS_MAX_THREADS": "2",
        "RAYON_NUM_THREADS": "2",
    }
    proc = subprocess.run(
        [str(venv_python), "-c", dedent(script)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        cwd=repo,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return proc.stdout


def _prepare_app_venv(tmp_path: Path) -> Path:
    venv = tmp_path / "app-venv"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "venv",
            "--without-pip",
            "--system-site-packages",
            str(venv),
        ],
        check=True,
    )
    site_root = next((venv / "lib").glob("python*/site-packages"))
    package = site_root / APP_NAME
    package.mkdir(parents=True, exist_ok=True)
    (package / "__init__.py").write_text(APP_SOURCE)
    dist_info = site_root / f"{APP_NAME}-1.0.dist-info"
    dist_info.mkdir(exist_ok=True)
    (dist_info / "METADATA").write_text(f"Name: {APP_NAME}\nVersion: 1.0\n")
    (dist_info / "RECORD").write_text(f"{APP_NAME}/__init__.py,,\n")
    return venv / "bin" / "python"


def test_array_artifact_retained_store_spawned_workers_and_inspection(
    tmp_path: Path,
) -> None:
    venv_python = _prepare_app_venv(tmp_path)
    store_root = tmp_path / "store"
    delta_root = store_root / "delta"
    staging_root = store_root / "staging"
    working_root = store_root / "working"

    driver_out = _run_in_app_subprocess(
        venv_python,
        f"""
        from pathlib import Path
        import json, os
        import polars as pl
        from artisan.orchestration import PipelineManager, StepDisposition
        from artisan.orchestration.runners import LocalRunner
        from artisan.schemas.orchestration.step_lifecycle import StepStatus
        from {APP_NAME} import (
            ConsumeArrays,
            MakeSubjects,
            MissingSubjectProducer,
            ProduceArrays,
        )

        driver_pid = os.getpid()
        runner = LocalRunner(cache_root=Path({str(tmp_path / "cache")!r}))
        with PipelineManager.create(
            "array-v1",
            {str(delta_root)!r},
            {str(staging_root)!r},
            working_root={str(working_root)!r},
            default_step_runner=runner,
            application_modules=({APP_NAME!r},),
        ) as manager:
            s0 = manager.run(MakeSubjects)
            assert s0.status == StepStatus.SUCCEEDED, s0.error
            s1 = manager.run(
                ProduceArrays,
                inputs={{
                    "subject_a": s0.output("subject_a"),
                    "subject_b": s0.output("subject_b"),
                }},
            )
            assert s1.status == StepStatus.SUCCEEDED, s1.error
            s2 = manager.run(
                ConsumeArrays,
                inputs={{
                    "single_cat": s1.output("single_cat"),
                    "self_pair": s1.output("self_pair"),
                    "multi_sparse": s1.output("multi_sparse"),
                    "sub_array": s1.output("sub_array"),
                }},
            )
            assert s2.status == StepStatus.SUCCEEDED, s2.error
            summary = manager.finalize()
            assert summary["overall_success"]
            run1_id = manager.config.pipeline_run_id

        # Unadmitted subject_id fails required_references enforcement
        with PipelineManager.create(
            "array-v1-missing-ref",
            {str(delta_root)!r},
            {str(staging_root)!r},
            working_root={str(working_root)!r},
            default_step_runner=runner,
            application_modules=({APP_NAME!r},),
        ) as manager3:
            bad = manager3.run(MissingSubjectProducer)
            assert bad.status == StepStatus.FAILED
            manager3.finalize()

        # Cache-eligible runner verifies cache reuse across ArrayArtifact & SubArrayArtifact
        from integration.conftest import create_native_pipeline

        cache_delta = Path({str(tmp_path / "cache-store" / "delta")!r})
        cache_staging = Path({str(tmp_path / "cache-store" / "staging")!r})
        cache_working = Path({str(tmp_path / "cache-store" / "working")!r})
        with create_native_pipeline(
            name="array-cache-seed",
            delta_root=cache_delta,
            staging_root=cache_staging,
            working_root=cache_working,
            application_modules=({APP_NAME!r},),
        ) as seed_mgr:
            cs0 = seed_mgr.run(MakeSubjects)
            assert cs0.status == StepStatus.SUCCEEDED, cs0.error
            cs1 = seed_mgr.run(
                ProduceArrays,
                inputs={{
                    "subject_a": cs0.output("subject_a"),
                    "subject_b": cs0.output("subject_b"),
                }},
            )
            assert cs1.status == StepStatus.SUCCEEDED, cs1.error
            cs2 = seed_mgr.run(
                ConsumeArrays,
                inputs={{
                    "single_cat": cs1.output("single_cat"),
                    "self_pair": cs1.output("self_pair"),
                    "multi_sparse": cs1.output("multi_sparse"),
                    "sub_array": cs1.output("sub_array"),
                }},
            )
            assert cs2.status == StepStatus.SUCCEEDED, cs2.error
            seed_mgr.finalize()

        with create_native_pipeline(
            name="array-cache-hit",
            delta_root=cache_delta,
            staging_root=cache_staging,
            working_root=cache_working,
            application_modules=({APP_NAME!r},),
        ) as manager2:
            c0 = manager2.run(MakeSubjects)
            assert c0.disposition == StepDisposition.CACHE_HIT
            c1 = manager2.run(
                ProduceArrays,
                inputs={{
                    "subject_a": c0.output("subject_a"),
                    "subject_b": c0.output("subject_b"),
                }},
            )
            assert c1.disposition == StepDisposition.CACHE_HIT
            c2 = manager2.run(
                ConsumeArrays,
                inputs={{
                    "single_cat": c1.output("single_cat"),
                    "self_pair": c1.output("self_pair"),
                    "multi_sparse": c1.output("multi_sparse"),
                    "sub_array": c1.output("sub_array"),
                }},
            )
            assert c2.disposition == StepDisposition.CACHE_HIT
            manager2.finalize()

        print(json.dumps({{"driver_pid": driver_pid, "run1_id": run1_id}}))
        """,
    )
    meta = json.loads(driver_out.strip().splitlines()[-1])
    driver_pid = meta["driver_pid"]
    run1_id = meta["run1_id"]

    # Fresh reader process verifies Delta persistence, Enum round-trip, materialization, and inspection
    _run_in_app_subprocess(
        venv_python,
        f"""
        import json
        from pathlib import Path
        from unittest.mock import patch
        import polars as pl
        import pyarrow.ipc as ipc
        from artisan.registry import bootstrap_applications
        from artisan.storage import ArtifactStore
        from artisan.visualization import inspect_arrays, inspect_metrics, inspect_step
        import artisan.visualization._read as viz_read

        manifest = json.loads(Path({str(delta_root / "_artisan/store.json")!r}).read_text())
        assert manifest == {{"domain": "artisan.retained-store", "schema_version": 1}}

        bootstrap_applications(({APP_NAME!r},))
        from {APP_NAME} import SubArrayArtifact

        store = ArtifactStore({str(delta_root)!r})
        metrics_df = inspect_metrics({str(delta_root)!r}, step_number=2, pipeline_run_id={run1_id!r})
        assert metrics_df.height == 1
        row = metrics_df.row(0, named=True)
        assert row["worker_pid"] != {driver_pid}
        assert row["cat_dtype"] == "Enum(categories=['helix', 'sheet', 'loop'])"
        assert row["pair_sum"] == 13.0
        assert row["sparse_nnz"] == 2
        assert row["sub_sum"] == 60

        # inspect_arrays discovers both 'array' and 'sub_array' without reading payload
        with patch(
            "artisan.visualization.inspect.registered_rows",
            wraps=viz_read.registered_rows,
        ) as spy:
            all_arrays = inspect_arrays({str(delta_root)!r}, pipeline_run_id={run1_id!r})
        assert spy.call_count >= 1
        for call in spy.call_args_list:
            cols = call.kwargs.get("columns")
            assert cols is not None and "payload" not in cols

        assert all_arrays.height == 5
        assert set(all_arrays["artifact_type"].to_list()) == {{"array", "sub_array"}}
        assert set(all_arrays["array_name"].to_list()) == {{
            "unbound_scores",
            "dssp",
            "pae",
            "contacts",
            "sub_scores",
        }}

        sub_only = inspect_arrays(
            {str(delta_root)!r},
            artifact_type="sub_array",
            pipeline_run_id={run1_id!r},
        )
        assert sub_only.height == 1
        assert sub_only["array_name"].to_list() == ["sub_scores"]

        step1_summary = inspect_step({str(delta_root)!r}, 1, pipeline_run_id={run1_id!r})
        assert any("pae float32 [3, 3] dense" in d for d in step1_summary["details"].to_list())
        assert any("sub_scores int32 [3] dense" in d for d in step1_summary["details"].to_list())

        # Verify ArtifactStore hydration preserves pl.Enum, SubArrayArtifact class, and .arrow materialization
        dssp_id = all_arrays.filter(pl.col("array_name") == "dssp")["artifact_id"][0]
        dssp = store.get_artifact(dssp_id)
        assert dssp.to_polars().schema["values"] == pl.Enum(["helix", "sheet", "loop"])

        sub_id = sub_only["artifact_id"][0]
        sub_art = store.get_artifact(sub_id)
        assert isinstance(sub_art, SubArrayArtifact)
        assert sub_art.to_numpy().tolist() == [10, 20, 30]

        mat_dir = Path({str(tmp_path / "mat")!r})
        mat_dir.mkdir(exist_ok=True)
        mat_path = dssp.materialize_to(str(mat_dir))
        assert mat_path.endswith(".arrow")
        with ipc.open_file(mat_path) as reader:
            meta = json.loads(reader.read_all().schema.metadata[b"artisan.array"].decode())
        assert meta["categories"] == ["helix", "sheet", "loop"]

        # Verify reference provenance edges on unbound, single, self-pair, and multi-subject arrays
        subj_ids = store.provenance.load_artifact_ids_by_type("metric", step_numbers=[0])
        assert len(subj_ids) == 2
        unbound_id = all_arrays.filter(pl.col("array_name") == "unbound_scores")[
            "artifact_id"
        ][0]
        assert store.provenance.get_direct_ancestors(unbound_id) == []
        unbound_art = store.get_artifact(unbound_id)
        assert unbound_art.metadata["worker_pid"] != {driver_pid}
        assert len(store.provenance.get_direct_ancestors(dssp_id)) == 1
        pae_id = all_arrays.filter(pl.col("array_name") == "pae")["artifact_id"][0]
        pae_ancestors = store.provenance.get_direct_ancestors(pae_id)
        assert len(pae_ancestors) == 1
        contacts_id = all_arrays.filter(pl.col("array_name") == "contacts")[
            "artifact_id"
        ][0]
        contacts_ancestors = store.provenance.get_direct_ancestors(contacts_id)
        assert set(contacts_ancestors) == subj_ids
        """,
    )
