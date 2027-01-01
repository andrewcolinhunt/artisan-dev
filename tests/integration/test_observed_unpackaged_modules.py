"""End-to-end bare LocalRunner execution of unpackaged sys.path / PYTHONPATH modules."""

from __future__ import annotations

import importlib
import os
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest
from fixtures.pipeline_store import pipeline_store

from artisan.composites.base.compiler import compile_definition
from artisan.execution.environments.observed_worker import ObservedWorker
from artisan.execution.local_assignment import PreparedLocalBindings
from artisan.operations.base import OperationDefinition
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.runners import LocalRunner
from artisan.registry.discovery import _reset_bootstrapped_applications
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]


def _write_unpackaged_suite(proto_dir: Path) -> None:
    proto_dir.mkdir(parents=True, exist_ok=True)
    (proto_dir / "proto_helper.py").write_text(
        "def compute_bonus(seed: int) -> int:\n    return seed * 10 + 7\n",
        encoding="utf-8",
    )
    (proto_dir / "proto_app.py").write_text(
        dedent(
            """\
            from pydantic import Field
            from artisan.schemas.artifact.metric import MetricArtifact
            from artisan.schemas.artifact.registry import ArtifactTypeDef

            class ProtoNote(MetricArtifact):
                artifact_type: str = Field(default="proto_unpacked_note", frozen=True)

            class ProtoNoteType(ArtifactTypeDef):
                key = "proto_unpacked_note"
                table_path = "artifacts/proto_unpacked_notes"
                model = ProtoNote
                required_references = None
            """
        ),
        encoding="utf-8",
    )
    (proto_dir / "proto_ops.py").write_text(
        dedent(
            """\
            from enum import StrEnum
            from typing import Any, ClassVar
            from pydantic import BaseModel

            from artisan.execution import CalledOperation, run_operation
            from artisan.operations.base import OperationDefinition
            from artisan.schemas import (
                ArtifactResult,
                ExecuteInput,
                InputSpec,
                MetricArtifact,
                OutputSpec,
                PostprocessInput,
                PreprocessInput,
                RunnerResources,
            )
            from proto_app import ProtoNote

            class ProtoCreator(OperationDefinition):
                name = "proto_unpacked_creator"
                class OutputRole(StrEnum):
                    notes = "notes"
                outputs: ClassVar = {
                    "notes": OutputSpec(
                        artifact_type="proto_unpacked_note",
                        derives_from={"inputs": []},
                    )
                }
                class Params(BaseModel):
                    seed: int = 1
                params: Params = Params()

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    import proto_helper
                    return {"score": proto_helper.compute_bonus(self.params.seed)}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    result = ArtifactResult()
                    result.add_artifact(
                        "notes",
                        ProtoNote.draft(
                            {"score": inputs.memory_outputs["score"][0]},
                            "proto_note",
                            step_number=inputs.step_number,
                        ),
                        sources={},
                    )
                    return result

            class ProtoCurator(OperationDefinition):
                name = "proto_unpacked_curator"
                class InputRole(StrEnum):
                    notes = "notes"
                class OutputRole(StrEnum):
                    notes = "notes"
                inputs: ClassVar = {"notes": InputSpec(artifact_type="proto_unpacked_note")}
                outputs: ClassVar = {
                    "notes": OutputSpec(
                        artifact_type="proto_unpacked_note",
                        derives_from={"inputs": ["notes"]},
                    )
                }

                def execute_curator(
                    self, inputs: dict[str, Any], step_number: int, artifact_store: Any
                ) -> ArtifactResult:
                    result = ArtifactResult()
                    for aid in inputs["notes"]["artifact_id"].to_list():
                        item = artifact_store.get_artifact(aid)
                        assert isinstance(item, ProtoNote)
                        result.add_artifact(
                            "notes",
                            ProtoNote.draft(
                                {"score": int(item.values["score"]) + 1},
                                "curated_proto_note",
                                step_number=step_number,
                            ),
                            sources={"notes": [item.artifact_id]},
                        )
                    return result

            class ProtoCommandAdapter(OperationDefinition):
                name = "proto_unpacked_cmd_adapter"
                run_function_as_command = True
                class OutputRole(StrEnum):
                    metrics = "metrics"
                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": []},
                    )
                }
                class Params(BaseModel):
                    seed: int = 2
                params: Params = Params()

                def execute_function(self, inputs: ExecuteInput) -> None:
                    import json
                    from pathlib import Path
                    import proto_helper
                    assert inputs.execute_dir is not None
                    (Path(inputs.execute_dir) / "out.json").write_text(
                        json.dumps({"val": proto_helper.compute_bonus(self.params.seed)}),
                        encoding="utf-8",
                    )

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    import json
                    from pathlib import Path
                    payload = json.loads(Path(inputs.file_outputs[0]).read_text(encoding="utf-8"))
                    result = ArtifactResult()
                    result.add_artifact(
                        "metrics",
                        MetricArtifact.draft(
                            {"val": payload["val"]},
                            "cmd_metric",
                            step_number=inputs.step_number,
                        ),
                        sources={},
                    )
                    return result

            class ProtoCallee(OperationDefinition):
                name = "proto_unpacked_callee"
                class OutputRole(StrEnum):
                    metrics = "metrics"
                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": []},
                    )
                }
                class Params(BaseModel):
                    delta: int = 5
                params: Params = Params()

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    import proto_helper
                    return {"val": proto_helper.compute_bonus(self.params.delta)}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    result = ArtifactResult()
                    result.add_artifact(
                        "metrics",
                        MetricArtifact.draft(
                            {"val": inputs.memory_outputs["val"][0]},
                            "callee_m",
                            step_number=inputs.step_number,
                        ),
                        sources={},
                    )
                    return result

            class ProtoCaller(OperationDefinition):
                name = "proto_unpacked_caller"
                class OutputRole(StrEnum):
                    metrics = "metrics"
                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": []},
                    )
                }

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    res = run_operation(ProtoCallee, selection_key="helper_op")
                    val = int(res.artifacts["metrics"][0].values["val"])
                    return {"val": val}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    result = ArtifactResult()
                    result.add_artifact(
                        "metrics",
                        MetricArtifact.draft(
                            {"val": inputs.memory_outputs["val"][0]},
                            "caller_m",
                            step_number=inputs.step_number,
                        ),
                        sources={},
                    )
                    return result
            """
        ),
        encoding="utf-8",
    )
    ns_dir = proto_dir / "proto_ns_pkg" / "nested"
    ns_dir.mkdir(parents=True)
    (ns_dir / "ns_ops.py").write_text(
        dedent(
            """\
            from enum import StrEnum
            from typing import Any, ClassVar
            from artisan.operations.base import OperationDefinition
            from artisan.schemas import ArtifactResult, ExecuteInput, MetricArtifact, OutputSpec, PostprocessInput

            class ProtoNamespaceOp(OperationDefinition):
                name = "proto_unpacked_ns_op"
                class OutputRole(StrEnum):
                    metrics = "metrics"
                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": []},
                    )
                }

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    import proto_helper
                    return {"val": proto_helper.compute_bonus(4)}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    result = ArtifactResult()
                    result.add_artifact(
                        "metrics",
                        MetricArtifact.draft(
                            {"val": inputs.memory_outputs["val"][0]},
                            "ns_m",
                            step_number=inputs.step_number,
                        ),
                        sources={},
                    )
                    return result
            """
        ),
        encoding="utf-8",
    )


def test_bare_local_runner_executes_unpackaged_ops_apps_cmd_adapter_and_callbacks(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proto_dir = tmp_path / "proto_src"
    _write_unpackaged_suite(proto_dir)
    monkeypatch.syspath_prepend(str(proto_dir))
    previous_bootstrapped = _reset_bootstrapped_applications()
    try:
        proto_ops = importlib.import_module("proto_ops")
        ns_ops = importlib.import_module("proto_ns_pkg.nested.ns_ops")
        runner = LocalRunner(cache_root=tmp_path / "env_cache")

        # Software binding on bare LocalRunner() stays non-cacheable and captures extra_sys_path.
        bindings = runner.resolve(
            compile_definition(proto_ops.ProtoCreator),
            RunnerResources(),
            application_modules=("proto_app",),
        )
        assert isinstance(bindings, PreparedLocalBindings)
        assert bindings.software_cacheable is False
        assert isinstance(bindings.worker, ObservedWorker)
        assert proto_dir.resolve() in bindings.worker.extra_sys_path

        # Prepared LocalRunner(environment=...) MUST still strictly reject unpackaged modules!
        prepared_runner = LocalRunner(
            environment=Environment.from_pixi(REPO_ROOT / "pyproject.toml"),
            cache_root=tmp_path / "env_cache",
        )
        with pytest.raises(ValueError, match="no unique qualified distribution owner"):
            prepared_runner.prepare(
                proto_ops.ProtoCreator, application_modules=("proto_app",)
            )

        with PipelineManager.create(
            "unpackaged-proto-run",
            **pipeline_env,
            default_step_runner=runner,
            application_modules=("proto_app",),
        ) as pipeline:
            # 1. Creator + custom ArtifactTypeDef + lazy sibling helper import.
            step0 = pipeline.run(proto_ops.ProtoCreator, params={"seed": 3})
            assert step0.status == StepStatus.SUCCEEDED, step0.error
            assert step0.disposition == StepDisposition.EXECUTED

            # 2. Curator hydrating custom ArtifactTypeDef across steps.
            step1 = pipeline.run(
                proto_ops.ProtoCurator, inputs={"notes": step0.output("notes")}
            )
            assert step1.status == StepStatus.SUCCEEDED, step1.error
            (curated_role,) = read_current_step_outputs(
                pipeline_store(pipeline), step1.step_run_id
            )
            assert curated_role.occurrences[0].artifact.values["score"] == 38

            # 3. Namespace package operation.
            step2 = pipeline.run(ns_ops.ProtoNamespaceOp)
            assert step2.status == StepStatus.SUCCEEDED, step2.error
            (ns_role,) = read_current_step_outputs(
                pipeline_store(pipeline), step2.step_run_id
            )
            assert ns_role.occurrences[0].artifact.values["val"] == 47

            # 4. run_function_as_command = True (merges extra_sys_path into PYTHONPATH).
            step3 = pipeline.run(proto_ops.ProtoCommandAdapter, params={"seed": 2})
            assert step3.status == StepStatus.SUCCEEDED, step3.error
            (cmd_role,) = read_current_step_outputs(
                pipeline_store(pipeline), step3.step_run_id
            )
            assert cmd_role.occurrences[0].artifact.values["val"] == 27

            # 5. In-process CalledOperation callback.
            from artisan.execution import CalledOperation

            step4 = pipeline.run(
                proto_ops.ProtoCaller,
                called_operations={
                    "helper_op": CalledOperation(proto_ops.ProtoCallee, {"delta": 3})
                },
            )
            assert step4.status == StepStatus.SUCCEEDED, step4.error
            (cb_role,) = read_current_step_outputs(
                pipeline_store(pipeline), step4.step_run_id
            )
            assert cb_role.occurrences[0].artifact.values["val"] == 37

            # 6. Isolated CalledOperation callback via _isolated_callback_worker (--observed-config).
            from artisan.execution import run_operation
            from artisan.execution.callback_router import (
                CallbackRouter,
                CallbackServer,
                IsolatedLocalCallbackDispatcher,
            )
            from artisan.execution.environments.called_operations import (
                seal_callee_payload,
            )
            from artisan.execution.environments.observed_worker import (
                observe_current_worker,
            )
            from artisan.schemas.execution.called_operations import (
                IsolatedLocalCalledOperation,
            )
            from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES

            iso_worker = observe_current_worker(TRANSPORT_PACKAGES)
            iso_plan = compile_definition(
                proto_ops.ProtoCaller,
                called_operations={
                    "iso": CalledOperation(proto_ops.ProtoCallee, {"delta": 6}),
                },
            )
            iso_captured = iso_plan.called_operations[0]
            iso_bindings = PreparedLocalBindings(
                worker=iso_worker,
                tools=(),
                pixi=Path("/bin/true"),
                system_env=Path("/usr/bin/env"),
                launcher=None,
            )
            sealed = seal_callee_payload(
                iso_captured,
                iso_bindings,
                compatibility=iso_worker.compatibility,
            )
            iso_entry = IsolatedLocalCalledOperation(
                contract=iso_captured.contract,
                callee_software_digest=iso_bindings.software_digest,
                callee_payload=sealed,
            )
            dispatcher = IsolatedLocalCallbackDispatcher(
                callees={"iso": iso_entry},
                worker_profile=iso_bindings.worker_profile,
                runtime_env={},
            )
            router = CallbackRouter(
                prepared={"iso": iso_entry},
                in_process_targets={},
                worker_target=iso_worker,
                pixi=Path("/bin/true"),
                system_env=Path("/usr/bin/env"),
                runtime_env={},
                working_root=tmp_path / "iso_cb_work",
                step_number=5,
                isolated_dispatcher=dispatcher,
            )
            with CallbackServer(router, callback_dir=tmp_path / "iso_cb_dir") as server:
                for key, value in server.env_vars().items():
                    monkeypatch.setenv(key, value)
                iso_res = run_operation(proto_ops.ProtoCallee, selection_key="iso")
                assert int(iso_res.artifacts["metrics"][0].values["val"]) == 67

        # Changing sys.path between Step 0 and Step 1 changes ObservedWorker.digest.
        extra_dir = tmp_path / "extra_search"
        extra_dir.mkdir()
        monkeypatch.syspath_prepend(str(extra_dir))
        bindings_after = runner.resolve(
            compile_definition(proto_ops.ProtoCreator),
            RunnerResources(),
            application_modules=("proto_app",),
        )
        assert isinstance(bindings_after, PreparedLocalBindings)
        assert bindings_after.worker.digest != bindings.worker.digest
    finally:
        _reset_bootstrapped_applications(previous_bootstrapped)
        ArtifactTypeDef._registry.pop("proto_unpacked_note", None)
        for op_name in (
            "proto_unpacked_creator",
            "proto_unpacked_curator",
            "proto_unpacked_cmd_adapter",
            "proto_unpacked_callee",
            "proto_unpacked_caller",
            "proto_unpacked_ns_op",
        ):
            OperationDefinition._registry.pop(op_name, None)
        for mod_name in (
            "proto_ops",
            "proto_app",
            "proto_helper",
            "proto_ns_pkg.nested.ns_ops",
            "proto_ns_pkg.nested",
            "proto_ns_pkg",
        ):
            sys.modules.pop(mod_name, None)


def test_bare_local_runner_executes_unpackaged_module_via_pythonpath_subprocess(
    tmp_path: Path,
) -> None:
    proto_dir = tmp_path / "pp_ops"
    proto_dir.mkdir()
    (proto_dir / "pp_mod.py").write_text(
        dedent(
            """\
            from enum import StrEnum
            from typing import Any, ClassVar
            from artisan.operations.base import OperationDefinition
            from artisan.schemas import ArtifactResult, ExecuteInput, MetricArtifact, OutputSpec, PostprocessInput

            class PpOp(OperationDefinition):
                name = "pp_subprocess_op"
                class OutputRole(StrEnum):
                    metrics = "metrics"
                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": []},
                    )
                }

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    return {"ok": 123}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    result = ArtifactResult()
                    result.add_artifact(
                        "metrics",
                        MetricArtifact.draft(
                            {"ok": 123}, "pp", step_number=inputs.step_number
                        ),
                        sources={},
                    )
                    return result
            """
        ),
        encoding="utf-8",
    )
    script = dedent(
        f"""\
        from pathlib import Path
        from artisan.orchestration import PipelineManager
        from artisan.schemas.orchestration.step_lifecycle import StepStatus
        from pp_mod import PpOp

        root = Path({str(tmp_path / "run")!r})
        with PipelineManager.create(
            "pp-subproc",
            delta_root=str(root / "delta"),
            staging_root=str(root / "staging"),
            working_root=str(root / "work"),
            display=False,
        ) as pipeline:
            step = pipeline.run(PpOp)
            assert step.status == StepStatus.SUCCEEDED, step.error
        print("pp_ok")
        """
    )
    env = {
        **os.environ,
        "PYTHONPATH": str(proto_dir),
        "POLARS_MAX_THREADS": "2",
        "OMP_NUM_THREADS": "1",
    }
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "pp_ok" in proc.stdout
