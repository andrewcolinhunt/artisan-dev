"""End-to-end prepared LocalRunner execution with uninstalled extra_packages overlay."""

from __future__ import annotations

import hashlib
import importlib
import platform
import sys
from pathlib import Path
from textwrap import dedent

import pytest

from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.execution.environments.native import lookup_native_environment
from artisan.operations.base import OperationDefinition
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.runners import LocalRunner
from artisan.registry.discovery import _reset_bootstrapped_applications
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.storage.core.artifact_store import ArtifactStore
from fixtures.pipeline_store import pipeline_store

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]


def _write_overlay_package(root: Path, *, multiplier: float) -> Path:
    pkg = root / "ext_overlay_demo"
    pkg.mkdir(parents=True, exist_ok=True)
    (root / ".gitignore").write_text("__pycache__/\n*.pyc\n")
    (root / "pyproject.toml").write_text(
        dedent(
            """
            [build-system]
            requires = ["hatchling==1.31.0"]
            build-backend = "hatchling.build"

            [project]
            name = "ext-overlay-demo"
            version = "0.1.0"
            requires-python = ">=3.12"
            dependencies = ["dexterity-artisan"]

            [tool.hatch.build.targets.wheel]
            packages = ["ext_overlay_demo"]
            """
        ).lstrip()
    )
    (pkg / "__init__.py").write_text(
        '__artisan_operations__ = ("ext_overlay_demo.ops",)\n'
    )
    (pkg / "ops.py").write_text(
        dedent(
            f"""
            from __future__ import annotations

            from enum import StrEnum
            from typing import Any, ClassVar

            from pydantic import BaseModel, Field

            from artisan.composites import CompositeContext, CompositeDefinition
            from artisan.operations.base import OperationDefinition
            from artisan.operations.examples import DataGenerator
            from artisan.schemas import (
                ArtifactResult,
                ArtifactTypes,
                ExecuteInput,
                InputSpec,
                MetricArtifact,
                OutputSpec,
                PostprocessInput,
                PreprocessInput,
            )


            class OverlayScaleMetric(OperationDefinition):
                name: ClassVar[str] = "ext_overlay_scale_metric"
                description: ClassVar[str] = "Compute a scaled row metric in an overlay op."

                class InputRole(StrEnum):
                    dataset = "dataset"

                class OutputRole(StrEnum):
                    metrics = "metrics"

                inputs: ClassVar[dict[str, InputSpec]] = {{
                    InputRole.dataset: InputSpec(
                        artifact_type=ArtifactTypes.CSV,
                        materialize=False,
                    ),
                }}
                outputs: ClassVar[dict[str, OutputSpec]] = {{
                    OutputRole.metrics: OutputSpec(
                        artifact_type=ArtifactTypes.METRIC,
                        derives_from={{"inputs": ["dataset"]}},
                    ),
                }}

                class Params(BaseModel):
                    base_score: float = Field(
                        default=10.0, description="Base score before scaling."
                    )

                params: Params = Params()

                def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
                    artifacts = inputs.input_artifacts[self.InputRole.dataset]
                    return {{"ids": [item.artifact_id for item in artifacts]}}

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    value = self.params.base_score * {multiplier!r}
                    return {{
                        "scores": [
                            {{"source_id": artifact_id, "scaled": value}}
                            for artifact_id in inputs.inputs["ids"]
                        ]
                    }}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    artifacts = []
                    lineage = []
                    for index, row in enumerate(inputs.memory_outputs["scores"]):
                        metric = MetricArtifact.draft(
                            content={{"scaled": row["scaled"]}},
                            original_name=f"scaled_{{row['source_id'][:8]}}",
                            step_number=inputs.step_number,
                        )
                        artifacts.append(metric)
                        lineage.append(
                            {{
                                "draft_index": index,
                                "source_artifact_id": row["source_id"],
                                "source_role": self.InputRole.dataset,
                            }}
                        )
                    return ArtifactResult(
                        success=True,
                        artifacts={{self.OutputRole.metrics: artifacts}},
                        lineage={{self.OutputRole.metrics: lineage}},
                    )


            class OverlayGenerateAndScale(CompositeDefinition):
                name: ClassVar[str] = "ext_overlay_generate_and_scale"
                description: ClassVar[str] = "Compose built-in DataGenerator with overlay op."

                class OutputRole(StrEnum):
                    dataset = "dataset"
                    metrics = "metrics"

                outputs: ClassVar[dict[str, OutputSpec]] = {{
                    OutputRole.dataset: OutputSpec(artifact_type=ArtifactTypes.CSV),
                    OutputRole.metrics: OutputSpec(artifact_type=ArtifactTypes.METRIC),
                }}

                class Params(BaseModel):
                    count: int = Field(default=1, description="Number of datasets.")
                    seed: int = Field(default=7, description="Deterministic seed.")

                params: Params = Params()

                def compose(self, ctx: CompositeContext) -> None:
                    generated = ctx.call(
                        DataGenerator,
                        name="generate",
                        params={{"count": self.params.count, "seed": self.params.seed}},
                    )
                    scored = ctx.call(
                        OverlayScaleMetric,
                        name="scale",
                        inputs={{"dataset": generated.output("datasets")}},
                    )
                    ctx.output("dataset", generated.output("datasets"))
                    ctx.output("metrics", scored.output("metrics"))
            """
        ).lstrip()
    )
    return root


@pytest.mark.skipif(
    sys.platform != "linux" or platform.machine() != "x86_64",
    reason="Prepared native Pixi worker execution requires Linux x86-64",
)
def test_extra_packages_overlay_end_to_end_cache_and_invalidation(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest_before = hashlib.sha256(
        (REPO_ROOT / "pyproject.toml").read_bytes()
    ).hexdigest()
    lock_before = hashlib.sha256((REPO_ROOT / "pixi.lock").read_bytes()).hexdigest()

    overlay_dir = _write_overlay_package(tmp_path / "overlay_pkg", multiplier=2.0)
    cache_root = tmp_path / "env_cache"
    worker_env = Environment.from_pixi(
        REPO_ROOT / "pyproject.toml",
        name="default",
        extra_packages=(overlay_dir,),
    )
    runner = LocalRunner(environment=worker_env, cache_root=cache_root)

    monkeypatch.syspath_prepend(str(overlay_dir))
    previous_bootstrapped = _reset_bootstrapped_applications()
    try:
        ops_mod = importlib.import_module("ext_overlay_demo.ops")
        runner.prepare(
            ops_mod.OverlayGenerateAndScale,
            application_modules=("ext_overlay_demo",),
        )

        # Run 1: executes inside isolated prepared worker with installed overlay wheel.
        with PipelineManager.create(
            "overlay-e2e-v1",
            **pipeline_env,
            default_step_runner=runner,
            application_modules=("ext_overlay_demo",),
        ) as pipeline:
            step1 = pipeline.run(
                ops_mod.OverlayGenerateAndScale, params={"count": 1, "seed": 7}
            )
            assert step1.status == StepStatus.SUCCEEDED, step1.error
            assert step1.disposition == StepDisposition.EXECUTED
            assert step1.succeeded_count == 1
            committer = pipeline_store(pipeline)
            outputs = {
                role.role: [occ.artifact.artifact_id for occ in role.occurrences]
                for role in read_current_step_outputs(committer, step1.step_run_id)
            }
            metric_ids = outputs["metrics"]
            dataset_ids = outputs["dataset"]
            assert len(metric_ids) == len(dataset_ids) == 1
            store = ArtifactStore(pipeline.config.delta_root)
            metric = store.get_artifact(metric_ids[0])
            assert isinstance(metric, MetricArtifact)
            assert metric.values["scaled"] == 20.0
            assert set(store.provenance.get_ancestor_ids(metric_ids[0])) == set(
                dataset_ids
            )

        # Run 2: identical overlay code hits scientific cache without re-executing.
        with PipelineManager.create(
            "overlay-e2e-v1-cached",
            **pipeline_env,
            default_step_runner=runner,
            application_modules=("ext_overlay_demo",),
        ) as pipeline:
            step2 = pipeline.run(
                ops_mod.OverlayGenerateAndScale, params={"count": 1, "seed": 7}
            )
            assert step2.status == StepStatus.SUCCEEDED, step2.error
            assert step2.disposition == StepDisposition.CACHE_HIT
            cached_outputs = {
                role.role: [occ.artifact.artifact_id for occ in role.occurrences]
                for role in read_current_step_outputs(
                    pipeline_store(pipeline), step2.step_run_id
                )
            }
            assert cached_outputs["metrics"] == metric_ids

        # Edit overlay code: lookup must fail immediately until re-prepared.
        _write_overlay_package(overlay_dir, multiplier=5.0)
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(worker_env, cache_root=cache_root)

        # Reload driver module, re-prepare overlay, and confirm cache miss + new result.
        OperationDefinition._registry.pop("ext_overlay_scale_metric", None)
        CompositeDefinition._registry.pop("ext_overlay_generate_and_scale", None)
        importlib.invalidate_caches()
        ops_mod = importlib.reload(ops_mod)
        runner.prepare(
            ops_mod.OverlayGenerateAndScale,
            application_modules=("ext_overlay_demo",),
        )
        with PipelineManager.create(
            "overlay-e2e-v2",
            **pipeline_env,
            default_step_runner=runner,
            application_modules=("ext_overlay_demo",),
        ) as pipeline:
            step3 = pipeline.run(
                ops_mod.OverlayGenerateAndScale, params={"count": 1, "seed": 7}
            )
            assert step3.status == StepStatus.SUCCEEDED, step3.error
            assert step3.disposition == StepDisposition.EXECUTED
            committer = pipeline_store(pipeline)
            new_outputs = {
                role.role: [occ.artifact.artifact_id for occ in role.occurrences]
                for role in read_current_step_outputs(committer, step3.step_run_id)
            }
            new_metric_ids = new_outputs["metrics"]
            assert new_metric_ids != metric_ids
            store = ArtifactStore(pipeline.config.delta_root)
            new_metric = store.get_artifact(new_metric_ids[0])
            assert isinstance(new_metric, MetricArtifact)
            assert new_metric.values["scaled"] == 50.0
    finally:
        _reset_bootstrapped_applications(previous_bootstrapped)
        sys.modules.pop("ext_overlay_demo.ops", None)
        sys.modules.pop("ext_overlay_demo", None)
        OperationDefinition._registry.pop("ext_overlay_scale_metric", None)
        CompositeDefinition._registry.pop("ext_overlay_generate_and_scale", None)

    # Base repo manifest and lockfile remain untouched.
    assert (
        hashlib.sha256((REPO_ROOT / "pyproject.toml").read_bytes()).hexdigest()
        == manifest_before
    )
    assert (
        hashlib.sha256((REPO_ROOT / "pixi.lock").read_bytes()).hexdigest()
        == lock_before
    )
