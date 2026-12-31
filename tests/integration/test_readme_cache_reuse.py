"""End-to-end prepared pipeline cache reuse across README edits."""

from __future__ import annotations

import importlib
import platform
import sys
from pathlib import Path
from textwrap import dedent

import pytest
from fixtures.pipeline_store import pipeline_store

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

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]


def _write_readme_demo_package(
    root: Path,
    *,
    dist_name: str,
    module_name: str,
    op_name: str,
    readme_text: str,
    package_readme_as_data: bool,
) -> Path:
    pkg = root / module_name
    pkg.mkdir(parents=True, exist_ok=True)
    (root / ".gitignore").write_text("__pycache__/\n*.pyc\n", encoding="utf-8")
    (root / "README.md").write_text(readme_text, encoding="utf-8")
    force_include = (
        f"\n[tool.hatch.build.targets.wheel.force-include]\n"
        f'"README.md" = "{module_name}/README.md"\n'
        if package_readme_as_data
        else ""
    )
    (root / "pyproject.toml").write_text(
        dedent(
            f"""
            [build-system]
            requires = ["hatchling"]
            build-backend = "hatchling.build"

            [project]
            name = "{dist_name}"
            version = "0.1.0"
            readme = "README.md"
            requires-python = ">=3.12"
            dependencies = ["dexterity-artisan"]

            [tool.hatch.build.targets.wheel]
            packages = ["{module_name}"]
            """
        ).lstrip()
        + force_include,
        encoding="utf-8",
    )
    (pkg / "__init__.py").write_text(
        f'__artisan_operations__ = ("{module_name}.ops",)\n',
        encoding="utf-8",
    )
    read_expr = (
        f'importlib.resources.files("{module_name}").joinpath("README.md").read_text(encoding="utf-8").strip()'
        if package_readme_as_data
        else '"constant-output"'
    )
    (pkg / "ops.py").write_text(
        dedent(
            f"""
            from __future__ import annotations

            import importlib.resources
            from enum import StrEnum
            from typing import Any, ClassVar

            from pydantic import BaseModel, Field

            from artisan.operations.base import OperationDefinition
            from artisan.schemas import (
                ArtifactResult,
                ArtifactTypes,
                ExecuteInput,
                MetricArtifact,
                OutputSpec,
                PostprocessInput,
                PreprocessInput,
            )


            class ReadmeProbeOp(OperationDefinition):
                name: ClassVar[str] = "{op_name}"
                description: ClassVar[str] = "Emit a deterministic metric for README cache tests."
                per_artifact_dispatch: ClassVar[bool] = False

                class OutputRole(StrEnum):
                    metrics = "metrics"

                inputs: ClassVar[dict[str, Any]] = {{}}
                outputs: ClassVar[dict[str, OutputSpec]] = {{
                    OutputRole.metrics: OutputSpec(
                        artifact_type=ArtifactTypes.METRIC,
                        derives_from={{"inputs": []}},
                    ),
                }}

                class Params(BaseModel):
                    seed: int = Field(default=1, description="Deterministic seed.")

                params: Params = Params()

                def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
                    return {{"seed": self.params.seed}}

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    return {{
                        "rows": [
                            {{"label": {read_expr}, "seed": inputs.inputs["seed"]}}
                        ]
                    }}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    row = inputs.memory_outputs["rows"][0]
                    metric = MetricArtifact.draft(
                        content={{"label": row["label"], "seed": row["seed"]}},
                        original_name="probe",
                        step_number=inputs.step_number,
                    )
                    return ArtifactResult(
                        success=True,
                        artifacts={{self.OutputRole.metrics: [metric]}},
                        lineage={{self.OutputRole.metrics: []}},
                    )
            """
        ).lstrip(),
        encoding="utf-8",
    )
    return root


@pytest.mark.skipif(
    sys.platform != "linux" or platform.machine() != "x86_64",
    reason="Prepared native Pixi worker execution requires Linux x86-64",
)
def test_native_pipeline_reuses_steps_across_readme_edits_and_misses_when_packaged(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cache_root = tmp_path / "env_cache"

    # Part 1: Omitted README — in-place (warm) and atomic-rename (cold) edits hit cache.
    omitted_dir = _write_readme_demo_package(
        tmp_path / "omitted_pkg",
        dist_name="readme-omitted-demo",
        module_name="readme_omitted_demo",
        op_name="readme_omitted_probe",
        readme_text="# Omitted README v1\n",
        package_readme_as_data=False,
    )
    omitted_env = Environment.from_pixi(
        REPO_ROOT / "pyproject.toml",
        name="default",
        extra_packages=(omitted_dir,),
    )
    omitted_runner = LocalRunner(environment=omitted_env, cache_root=cache_root)

    monkeypatch.syspath_prepend(str(omitted_dir))
    previous_bootstrapped = _reset_bootstrapped_applications()
    try:
        omitted_ops = importlib.import_module("readme_omitted_demo.ops")
        omitted_runner.prepare(
            omitted_ops.ReadmeProbeOp,
            application_modules=("readme_omitted_demo",),
        )
        prepared_v1 = lookup_native_environment(omitted_env, cache_root=cache_root)
        by_root = {pkg.root: pkg for pkg in prepared_v1.source.packages}
        assert by_root["."].ignored_readme == "README.md"
        assert (
            by_root[".artisan-overlays/readme-omitted-demo"].ignored_readme
            == "README.md"
        )
        assert "README.md" not in {item.path for item in prepared_v1.source.files}
        assert ".artisan-overlays/readme-omitted-demo/README.md" not in {
            item.path for item in prepared_v1.source.files
        }

        with PipelineManager.create(
            "readme-omitted-run-1",
            **pipeline_env,
            default_step_runner=omitted_runner,
            application_modules=("readme_omitted_demo",),
        ) as pipeline:
            step1 = pipeline.run(omitted_ops.ReadmeProbeOp, params={"seed": 7})
            assert step1.status == StepStatus.SUCCEEDED, step1.error
            assert step1.disposition == StepDisposition.EXECUTED
            (role1,) = read_current_step_outputs(
                pipeline_store(pipeline), step1.step_run_id
            )
            metric_ids_v1 = [occ.artifact.artifact_id for occ in role1.occurrences]

        # In-place edit -> unchanged digest and CACHE_HIT without re-preparing.
        (omitted_dir / "README.md").write_text(
            "# Omitted README v2 (in-place edit)\n\nExtra docs.\n",
            encoding="utf-8",
        )
        inplace_target = lookup_native_environment(omitted_env, cache_root=cache_root)
        assert inplace_target.digest == prepared_v1.digest

        with PipelineManager.create(
            "readme-omitted-run-2-inplace",
            **pipeline_env,
            default_step_runner=omitted_runner,
            application_modules=("readme_omitted_demo",),
        ) as pipeline:
            step2 = pipeline.run(omitted_ops.ReadmeProbeOp, params={"seed": 7})
            assert step2.status == StepStatus.SUCCEEDED, step2.error
            assert step2.disposition == StepDisposition.CACHE_HIT
            (role2,) = read_current_step_outputs(
                pipeline_store(pipeline), step2.step_run_id
            )
            assert [occ.artifact.artifact_id for occ in role2.occurrences] == (
                metric_ids_v1
            )

        # Atomic-rename edit -> still unchanged digest and CACHE_HIT.
        tmp_readme = omitted_dir / "README.md.tmp"
        tmp_readme.write_text("# Omitted README v3 (atomic rename)\n", encoding="utf-8")
        tmp_readme.replace(omitted_dir / "README.md")
        atomic_target = lookup_native_environment(omitted_env, cache_root=cache_root)
        assert atomic_target.digest == prepared_v1.digest

        with PipelineManager.create(
            "readme-omitted-run-3-atomic",
            **pipeline_env,
            default_step_runner=omitted_runner,
            application_modules=("readme_omitted_demo",),
        ) as pipeline:
            step3 = pipeline.run(omitted_ops.ReadmeProbeOp, params={"seed": 7})
            assert step3.status == StepStatus.SUCCEEDED, step3.error
            assert step3.disposition == StepDisposition.CACHE_HIT
            (role3,) = read_current_step_outputs(
                pipeline_store(pipeline), step3.step_run_id
            )
            assert [occ.artifact.artifact_id for occ in role3.occurrences] == (
                metric_ids_v1
            )
    finally:
        _reset_bootstrapped_applications(previous_bootstrapped)
        sys.modules.pop("readme_omitted_demo.ops", None)
        sys.modules.pop("readme_omitted_demo", None)
        OperationDefinition._registry.pop("readme_omitted_probe", None)

    # Part 2: Packaged-as-data README (force-include) — editing invalidates and updates bytes.
    packaged_dir = _write_readme_demo_package(
        tmp_path / "packaged_pkg",
        dist_name="readme-packaged-demo",
        module_name="readme_packaged_demo",
        op_name="readme_packaged_probe",
        readme_text="packaged-v1\n",
        package_readme_as_data=True,
    )
    packaged_env = Environment.from_pixi(
        REPO_ROOT / "pyproject.toml",
        name="default",
        extra_packages=(packaged_dir,),
    )
    packaged_runner = LocalRunner(environment=packaged_env, cache_root=cache_root)

    monkeypatch.syspath_prepend(str(packaged_dir))
    previous_bootstrapped = _reset_bootstrapped_applications()
    try:
        packaged_ops = importlib.import_module("readme_packaged_demo.ops")
        packaged_runner.prepare(
            packaged_ops.ReadmeProbeOp,
            application_modules=("readme_packaged_demo",),
        )
        pkg_target_v1 = lookup_native_environment(packaged_env, cache_root=cache_root)
        pkg_by_root = {pkg.root: pkg for pkg in pkg_target_v1.source.packages}
        assert (
            pkg_by_root[".artisan-overlays/readme-packaged-demo"].ignored_readme is None
        )

        with PipelineManager.create(
            "readme-packaged-run-1",
            **pipeline_env,
            default_step_runner=packaged_runner,
            application_modules=("readme_packaged_demo",),
        ) as pipeline:
            pstep1 = pipeline.run(packaged_ops.ReadmeProbeOp, params={"seed": 9})
            assert pstep1.status == StepStatus.SUCCEEDED, pstep1.error
            assert pstep1.disposition == StepDisposition.EXECUTED
            (prole1,) = read_current_step_outputs(
                pipeline_store(pipeline), pstep1.step_run_id
            )
            store = ArtifactStore(pipeline.config.delta_root)
            metric_v1 = store.get_artifact(prole1.occurrences[0].artifact.artifact_id)
            assert isinstance(metric_v1, MetricArtifact)
            assert metric_v1.values["label"] == "packaged-v1"

        # Editing packaged README invalidates lookup and re-executes with updated real bytes.
        (packaged_dir / "README.md").write_text("packaged-v2\n", encoding="utf-8")
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(packaged_env, cache_root=cache_root)

        packaged_runner.prepare(
            packaged_ops.ReadmeProbeOp,
            application_modules=("readme_packaged_demo",),
        )
        pkg_target_v2 = lookup_native_environment(packaged_env, cache_root=cache_root)
        assert pkg_target_v2.digest != pkg_target_v1.digest

        with PipelineManager.create(
            "readme-packaged-run-2",
            **pipeline_env,
            default_step_runner=packaged_runner,
            application_modules=("readme_packaged_demo",),
        ) as pipeline:
            pstep2 = pipeline.run(packaged_ops.ReadmeProbeOp, params={"seed": 9})
            assert pstep2.status == StepStatus.SUCCEEDED, pstep2.error
            assert pstep2.disposition == StepDisposition.EXECUTED
            (prole2,) = read_current_step_outputs(
                pipeline_store(pipeline), pstep2.step_run_id
            )
            store = ArtifactStore(pipeline.config.delta_root)
            metric_v2 = store.get_artifact(prole2.occurrences[0].artifact.artifact_id)
            assert isinstance(metric_v2, MetricArtifact)
            assert metric_v2.values["label"] == "packaged-v2"
    finally:
        _reset_bootstrapped_applications(previous_bootstrapped)
        sys.modules.pop("readme_packaged_demo.ops", None)
        sys.modules.pop("readme_packaged_demo", None)
        OperationDefinition._registry.pop("readme_packaged_probe", None)


def _write_pep517_probe_package(
    root: Path,
    *,
    backend: str,
    dist_name: str,
    module_name: str,
    op_name: str,
    readme_text: str,
    value: int,
    package_readme_as_data: bool = False,
) -> Path:
    """Create a setuptools or flit_core package with no local .gitignore."""
    if backend == "setuptools":
        pkg = root / "src" / module_name
        pkg.mkdir(parents=True, exist_ok=True)
        pkg_data = (
            f'\n[tool.setuptools.package-data]\n{module_name} = ["README.md"]\n'
            if package_readme_as_data
            else ""
        )
        readme_rel = (
            f"src/{module_name}/README.md" if package_readme_as_data else "README.md"
        )
        pyproject = (
            dedent(
                f"""
                [build-system]
                requires = ["setuptools"]
                build-backend = "setuptools.build_meta"

                [project]
                name = "{dist_name}"
                version = "0.1.0"
                readme = "{readme_rel}"
                requires-python = ">=3.12"
                dependencies = ["dexterity-artisan"]

                [tool.setuptools.packages.find]
                where = ["src"]
                """
            ).lstrip()
            + pkg_data
        )
    elif backend == "flit":
        pkg = root / module_name
        pkg.mkdir(parents=True, exist_ok=True)
        readme_rel = "README.md"
        pyproject = dedent(
            f"""
            [build-system]
            requires = ["flit_core>=3.2,<4"]
            build-backend = "flit_core.buildapi"

            [project]
            name = "{dist_name}"
            version = "0.1.0"
            description = "Flit PEP 517 probe package"
            readme = "{readme_rel}"
            requires-python = ">=3.12"
            dependencies = ["dexterity-artisan"]

            [tool.flit.module]
            name = "{module_name}"
            """
        ).lstrip()
    else:
        msg = f"Unsupported backend: {backend}"
        raise ValueError(msg)

    (root / "pyproject.toml").write_text(pyproject, encoding="utf-8")
    (root / readme_rel).write_text(readme_text, encoding="utf-8")
    (pkg / "__init__.py").write_text(
        f'__artisan_operations__ = ("{module_name}.ops",)\n',
        encoding="utf-8",
    )
    read_expr = (
        f'importlib.resources.files("{module_name}").joinpath("README.md").read_text(encoding="utf-8").strip()'
        if package_readme_as_data
        else f'"val-{value}"'
    )
    (pkg / "ops.py").write_text(
        dedent(
            f"""
            from __future__ import annotations

            import importlib.resources
            from enum import StrEnum
            from typing import Any, ClassVar

            from pydantic import BaseModel, Field

            from artisan.operations.base import OperationDefinition
            from artisan.schemas import (
                ArtifactResult,
                ArtifactTypes,
                ExecuteInput,
                MetricArtifact,
                OutputSpec,
                PostprocessInput,
                PreprocessInput,
            )


            class Pep517ProbeOp(OperationDefinition):
                name: ClassVar[str] = "{op_name}"
                description: ClassVar[str] = "Emit a deterministic metric from a PEP 517 package."
                per_artifact_dispatch: ClassVar[bool] = False

                class OutputRole(StrEnum):
                    metrics = "metrics"

                inputs: ClassVar[dict[str, Any]] = {{}}
                outputs: ClassVar[dict[str, OutputSpec]] = {{
                    OutputRole.metrics: OutputSpec(
                        artifact_type=ArtifactTypes.METRIC,
                        derives_from={{"inputs": []}},
                    ),
                }}

                class Params(BaseModel):
                    seed: int = Field(default=1, description="Deterministic seed.")

                params: Params = Params()

                def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
                    return {{"seed": self.params.seed}}

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    return {{
                        "rows": [
                            {{"label": {read_expr}, "seed": inputs.inputs["seed"]}}
                        ]
                    }}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    row = inputs.memory_outputs["rows"][0]
                    metric = MetricArtifact.draft(
                        content={{"label": row["label"], "seed": row["seed"]}},
                        original_name="pep517_probe",
                        step_number=inputs.step_number,
                    )
                    return ArtifactResult(
                        success=True,
                        artifacts={{self.OutputRole.metrics: [metric]}},
                        lineage={{self.OutputRole.metrics: []}},
                    )
            """
        ).lstrip(),
        encoding="utf-8",
    )
    return root


@pytest.mark.skipif(
    sys.platform != "linux" or platform.machine() != "x86_64",
    reason="Prepared native Pixi worker execution requires Linux x86-64",
)
def test_setuptools_and_flit_packages_in_git_repo_qualify_and_reuse_cache(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Setuptools and flit packages inside a git repo without local .gitignore qualify and cache-hit."""
    repo = tmp_path / "git_monorepo"
    (repo / ".git").mkdir(parents=True)
    (repo / ".gitignore").write_text("*.log\n*.tmp\n", encoding="utf-8")

    st_dir = _write_pep517_probe_package(
        repo / "packages" / "st_probe",
        backend="setuptools",
        dist_name="st-probe-demo",
        module_name="st_probe_demo",
        op_name="setuptools_probe_op",
        readme_text="# Setuptools README v1\n",
        value=1,
    )
    flit_dir = _write_pep517_probe_package(
        repo / "packages" / "flit_probe",
        backend="flit",
        dist_name="flit-probe-demo",
        module_name="flit_probe_demo",
        op_name="flit_probe_op",
        readme_text="# Flit README v1\n",
        value=2,
    )
    assert not (st_dir / ".gitignore").exists()
    assert not (flit_dir / ".gitignore").exists()

    cache_root = tmp_path / "env_cache"
    worker_env = Environment.from_pixi(
        REPO_ROOT / "pyproject.toml",
        name="default",
        extra_packages=(st_dir, flit_dir),
    )
    runner = LocalRunner(environment=worker_env, cache_root=cache_root)

    monkeypatch.syspath_prepend(str(st_dir / "src"))
    monkeypatch.syspath_prepend(str(flit_dir))
    previous_bootstrapped = _reset_bootstrapped_applications()
    try:
        st_ops = importlib.import_module("st_probe_demo.ops")
        flit_ops = importlib.import_module("flit_probe_demo.ops")
        app_modules = ("st_probe_demo", "flit_probe_demo")
        runner.prepare(st_ops.Pep517ProbeOp, application_modules=app_modules)
        runner.prepare(flit_ops.Pep517ProbeOp, application_modules=app_modules)

        target_v1 = lookup_native_environment(worker_env, cache_root=cache_root)
        by_root = {pkg.root: pkg for pkg in target_v1.source.packages}
        assert by_root[".artisan-overlays/st-probe-demo"].top_level_modules == (
            "st_probe_demo",
        )
        assert by_root[".artisan-overlays/st-probe-demo"].ignored_readme == "README.md"
        assert by_root[".artisan-overlays/flit-probe-demo"].top_level_modules == (
            "flit_probe_demo",
        )
        assert (
            by_root[".artisan-overlays/flit-probe-demo"].ignored_readme == "README.md"
        )

        # Run 1: both setuptools and flit operations execute cleanly.
        with PipelineManager.create(
            "pep517-run-1",
            **pipeline_env,
            default_step_runner=runner,
            application_modules=app_modules,
        ) as pipeline:
            step_st_1 = pipeline.run(st_ops.Pep517ProbeOp, params={"seed": 3})
            step_flit_1 = pipeline.run(flit_ops.Pep517ProbeOp, params={"seed": 5})
            assert step_st_1.status == StepStatus.SUCCEEDED, step_st_1.error
            assert step_flit_1.status == StepStatus.SUCCEEDED, step_flit_1.error
            assert step_st_1.disposition == StepDisposition.EXECUTED
            assert step_flit_1.disposition == StepDisposition.EXECUTED

        # Unpackaged README edits on BOTH packages preserve cache and pass resolve/lookup.
        (st_dir / "README.md").write_text("# Setuptools README v2\n", encoding="utf-8")
        (flit_dir / "README.md").write_text("# Flit README v2\n", encoding="utf-8")
        assert (
            lookup_native_environment(worker_env, cache_root=cache_root).digest
            == target_v1.digest
        )
        with PipelineManager.create(
            "pep517-run-2-readme",
            **pipeline_env,
            default_step_runner=runner,
            application_modules=app_modules,
        ) as pipeline:
            step_st_2 = pipeline.run(st_ops.Pep517ProbeOp, params={"seed": 3})
            step_flit_2 = pipeline.run(flit_ops.Pep517ProbeOp, params={"seed": 5})
            assert step_st_2.status == StepStatus.SUCCEEDED, step_st_2.error
            assert step_flit_2.status == StepStatus.SUCCEEDED, step_flit_2.error
            assert step_st_2.disposition == StepDisposition.CACHE_HIT
            assert step_flit_2.disposition == StepDisposition.CACHE_HIT

        # Code edits in either package fail resolve/lookup cleanly.
        st_py = st_dir / "src/st_probe_demo/ops.py"
        orig_st_py = st_py.read_text(encoding="utf-8")
        st_py.write_text(orig_st_py + "\n# code change\n", encoding="utf-8")
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(worker_env, cache_root=cache_root)
        st_py.write_text(orig_st_py, encoding="utf-8")

        flit_py = flit_dir / "flit_probe_demo/ops.py"
        orig_flit_py = flit_py.read_text(encoding="utf-8")
        flit_py.write_text(orig_flit_py + "\n# code change\n", encoding="utf-8")
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(worker_env, cache_root=cache_root)
        flit_py.write_text(orig_flit_py, encoding="utf-8")
    finally:
        _reset_bootstrapped_applications(previous_bootstrapped)
        for mod in (
            "st_probe_demo.ops",
            "st_probe_demo",
            "flit_probe_demo.ops",
            "flit_probe_demo",
        ):
            sys.modules.pop(mod, None)
        OperationDefinition._registry.pop("setuptools_probe_op", None)
        OperationDefinition._registry.pop("flit_probe_op", None)

    # Packaged README inside a setuptools package invalidates lookup on edit.
    st_pkg_dir = _write_pep517_probe_package(
        repo / "packages" / "st_pkg_readme",
        backend="setuptools",
        dist_name="st-pkg-readme",
        module_name="st_pkg_readme",
        op_name="setuptools_pkg_readme_op",
        readme_text="st-packaged-v1\n",
        value=1,
        package_readme_as_data=True,
    )
    st_pkg_env = Environment.from_pixi(
        REPO_ROOT / "pyproject.toml",
        name="default",
        extra_packages=(st_pkg_dir,),
    )
    st_pkg_runner = LocalRunner(environment=st_pkg_env, cache_root=cache_root)
    monkeypatch.syspath_prepend(str(st_pkg_dir / "src"))
    previous_bootstrapped = _reset_bootstrapped_applications()
    try:
        st_pkg_ops = importlib.import_module("st_pkg_readme.ops")
        st_pkg_runner.prepare(
            st_pkg_ops.Pep517ProbeOp, application_modules=("st_pkg_readme",)
        )
        pkg_target = lookup_native_environment(st_pkg_env, cache_root=cache_root)
        pkg_roots = {pkg.root: pkg for pkg in pkg_target.source.packages}
        assert pkg_roots[".artisan-overlays/st-pkg-readme"].ignored_readme is None
        (st_pkg_dir / "src/st_pkg_readme/README.md").write_text(
            "st-packaged-v2\n", encoding="utf-8"
        )
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(st_pkg_env, cache_root=cache_root)
    finally:
        _reset_bootstrapped_applications(previous_bootstrapped)
        sys.modules.pop("st_pkg_readme.ops", None)
        sys.modules.pop("st_pkg_readme", None)
        OperationDefinition._registry.pop("setuptools_pkg_readme_op", None)
