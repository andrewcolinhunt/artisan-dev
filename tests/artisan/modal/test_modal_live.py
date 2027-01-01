"""Live Modal cloud smoke tests covering CPU and GPU execution.

Excluded from default unit, integration, and notebook runs. Execute explicitly
via ``pixi run --locked -e dev test-modal`` or ``test-modal-seq`` with Modal
credentials configured (``MODAL_TOKEN_ID``/``MODAL_TOKEN_SECRET`` or
``~/.modal.toml``).
"""

from __future__ import annotations

import importlib.metadata
import json
import os
import platform
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from textwrap import dedent
from typing import Any, Literal

import pytest

pytestmark = pytest.mark.modal

_REPO_ROOT = Path(__file__).resolve().parents[3]
_QUALIFICATION_APP = _REPO_ROOT / "tests" / "qualification" / "modal" / "application"
_PINNED_PACKAGES = (
    "modal",
    "cloudpickle",
    "deltalake",
    "polars",
    "pyarrow",
    "pydantic",
    "pydantic-core",
)

_DRIVER = dedent(
    """
    from __future__ import annotations

    import json
    import shutil
    import sys
    from pathlib import Path

    from modal_qualification_app import NativeProbe, Seeds

    from artisan.modal import ModalRunner
    from artisan.orchestration import PipelineManager
    from artisan.orchestration.runner_api import (
        Environment,
        LocalRunner,
        RunnerResources,
    )
    from artisan.registry import bootstrap_applications
    from artisan.schemas import MetricArtifact
    from artisan.schemas.execution.batch_strategy import BatchStrategy
    from artisan.storage import ArtifactStore
    from artisan.storage.core.artifact_query import query_artifacts

    manifest = Path(sys.argv[1]).resolve(strict=True)
    cache_root = Path(sys.argv[2]).resolve()
    workspace = Path(sys.argv[3]).resolve()
    mode = sys.argv[4]
    gpu_type = sys.argv[5]
    app_name = sys.argv[6]

    applications = ("modal_qualification_app",)
    bootstrap_applications(applications)

    env = Environment.from_pixi(manifest)
    runner = ModalRunner(environment=env, app_name=app_name, cache_root=cache_root)
    if mode == "gpu":
        resources = RunnerResources(
            cpus=1,
            memory_gb=4,
            gpus=1,
            time_limit="00:05:00",
            extra={"gpu_type": gpu_type},
        )
        batch = BatchStrategy(artifacts_per_unit=1, units_per_worker=1, max_workers=1)
    else:
        resources = RunnerResources(cpus=1, memory_gb=4, time_limit="00:05:00")
        batch = BatchStrategy(artifacts_per_unit=1, units_per_worker=1, max_workers=2)

    params = {"gpu": mode == "gpu"}
    try:
        runner.prepare(
            NativeProbe,
            params=params,
            runner_resources=resources,
            application_modules=applications,
        )

        delta_root = str(workspace / "delta")
        staging_root = str(workspace / "staging")
        files_root = str(workspace / "files")
        working_root = str(workspace / "working")

        with PipelineManager.create(
            name=f"modal_smoke_{mode}",
            delta_root=delta_root,
            staging_root=staging_root,
            files_root=files_root,
            working_root=working_root,
            application_modules=applications,
        ) as pipeline:
            seed = pipeline.run(Seeds, step_runner=LocalRunner(), skip_cache=True)
            remote = pipeline.run(
                NativeProbe,
                name=f"modal_{mode}",
                inputs={"source": seed.output("values")},
                params=params,
                step_runner=runner,
                runner_resources=resources,
                batch_strategy=batch,
                skip_cache=True,
            )
            summary = pipeline.finalize()

        refs = query_artifacts(
            delta_root,
            artifact_type="metric",
            pipeline_run_id=pipeline.config.pipeline_run_id,
            storage=pipeline.config.storage,
            files_root=files_root,
        )
        store = ArtifactStore(
            delta_root,
            files_root=files_root,
            fs=pipeline.config.storage.filesystem(),
            storage_options=pipeline.config.storage.delta_storage_options(),
        )
        metrics: list[dict[str, object]] = []
        for item in refs:
            if item.current_step_number == remote.step_number:
                artifact = store.get_artifact(item.artifact_id, "metric")
                assert isinstance(artifact, MetricArtifact)
                metrics.append(artifact.values)
        metrics.sort(key=lambda row: int(row["input"]))

        payload = {
            "overall_success": summary["overall_success"],
            "status": remote.status.value,
            "disposition": remote.disposition.value if remote.disposition else None,
            "error": remote.error,
            "controller_python": sys.executable,
            "metrics": metrics,
        }
        print("__MODAL_SMOKE_RESULT__" + json.dumps(payload))
    finally:
        shutil.rmtree(workspace, ignore_errors=True)
    """
)


@dataclass(frozen=True)
class _ModalSmokeEnv:
    """Isolated wheel-installed controller and matching locked worker manifest."""

    workdir: Path
    manifest: Path
    controller_python: Path
    cache_root: Path


def _require_modal_credentials() -> None:
    has_env = bool(
        os.environ.get("MODAL_TOKEN_ID") and os.environ.get("MODAL_TOKEN_SECRET")
    )
    config_path = Path(
        os.environ.get("MODAL_CONFIG_PATH", str(Path.home() / ".modal.toml"))
    )
    if not (has_env or config_path.is_file()):
        pytest.fail(
            "Live Modal tests require MODAL_TOKEN_ID/MODAL_TOKEN_SECRET or ~/.modal.toml"
        )


def _find_pixi() -> Path:
    found = shutil.which("pixi")
    if found is not None:
        return Path(found)
    candidate = Path.home() / ".pixi" / "bin" / "pixi"
    if candidate.is_file():
        return candidate
    pytest.fail("Pixi executable is required to prepare the live Modal smoke project")


@pytest.fixture(scope="session")
def modal_smoke_env(tmp_path_factory: pytest.TempPathFactory) -> _ModalSmokeEnv:
    """Build current checkout wheels and lock one isolated Modal worker/controller project."""
    _require_modal_credentials()
    pixi = _find_pixi()
    workdir = tmp_path_factory.mktemp("artisan-modal-smoke-")
    wheels = workdir / "wheels"
    wheels.mkdir()

    for source in (_REPO_ROOT, _QUALIFICATION_APP):
        subprocess.run(
            [sys.executable, "-m", "build", "--wheel", "--outdir", str(wheels)],
            cwd=source,
            check=True,
            capture_output=True,
            text=True,
            timeout=180,
        )

    artisan_wheel = next(wheels.glob("dexterity_artisan-*.whl")).name
    app_wheel = next(wheels.glob("artisan_modal_qualification-*.whl")).name
    pins = "\n".join(
        f'{name} = "=={importlib.metadata.version(name)}"' for name in _PINNED_PACKAGES
    )
    manifest = workdir / "pixi.toml"
    manifest.write_text(
        dedent(
            f"""
            [workspace]
            name = "artisan-modal-smoke"
            channels = ["conda-forge"]
            platforms = ["linux-64"]

            [dependencies]
            python = "=={platform.python_version()}"

            [pypi-dependencies]
            dexterity-artisan = {{ path = "wheels/{artisan_wheel}", extras = ["modal"] }}
            artisan-modal-qualification = {{ path = "wheels/{app_wheel}" }}
            {pins}

            [environments]
            default = []
            controller = []
            """
        ).lstrip()
    )

    subprocess.run(
        [str(pixi), "lock", "--manifest-path", str(manifest)],
        cwd=workdir,
        check=True,
        capture_output=True,
        text=True,
        timeout=180,
    )
    subprocess.run(
        [
            str(pixi),
            "install",
            "--locked",
            "--manifest-path",
            str(manifest),
            "-e",
            "controller",
        ],
        cwd=workdir,
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )

    controller_python = workdir / ".pixi" / "envs" / "controller" / "bin" / "python"
    assert controller_python.is_file()
    return _ModalSmokeEnv(
        workdir=workdir,
        manifest=manifest,
        controller_python=controller_python,
        cache_root=workdir / "cache",
    )


def _stop_smoke_apps(app_prefix: str) -> None:
    listed = subprocess.run(
        [sys.executable, "-m", "modal", "app", "list", "--json"],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if listed.returncode != 0:
        msg = (
            f"modal app list failed (rc={listed.returncode}): "
            f"{listed.stderr or listed.stdout}"
        )
        raise RuntimeError(msg)
    for entry in json.loads(listed.stdout):
        description = str(entry.get("Description", ""))
        state = str(entry.get("State", ""))
        app_id = entry.get("App ID")
        if (
            (description == app_prefix or description.startswith(f"{app_prefix}-"))
            and state not in {"stopped", "stopping..."}
            and isinstance(app_id, str)
        ):
            stopped = subprocess.run(
                [sys.executable, "-m", "modal", "app", "stop", app_id],
                check=False,
                capture_output=True,
                text=True,
                timeout=60,
            )
            if stopped.returncode != 0:
                msg = (
                    f"modal app stop {app_id} failed (rc={stopped.returncode}): "
                    f"{stopped.stderr or stopped.stdout}"
                )
                raise RuntimeError(msg)


def _run_modal_case(
    env: _ModalSmokeEnv,
    tmp_path: Path,
    *,
    mode: Literal["cpu", "gpu"],
    gpu_type: str = "T4",
) -> dict[str, Any]:
    from uuid import uuid4

    workspace = tmp_path / f"run-{mode}"
    workspace.mkdir()
    app_name = f"artisan-smoke-{mode}-{uuid4().hex[:10]}"
    try:
        completed = subprocess.run(
            [
                str(env.controller_python),
                "-c",
                _DRIVER,
                str(env.manifest),
                str(env.cache_root),
                str(workspace),
                mode,
                gpu_type,
                app_name,
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=600,
        )
    finally:
        _stop_smoke_apps(app_name)
    assert completed.returncode == 0, (
        f"Modal {mode} smoke driver failed (rc={completed.returncode}):\n"
        f"STDOUT:\n{completed.stdout}\nSTDERR:\n{completed.stderr}"
    )
    marker = "__MODAL_SMOKE_RESULT__"
    for line in reversed(completed.stdout.splitlines()):
        if line.startswith(marker):
            result: dict[str, Any] = json.loads(line.removeprefix(marker))
            return result
    pytest.fail(
        f"Missing result payload in stdout:\n{completed.stdout}\nSTDERR:\n{completed.stderr}"
    )


def test_modal_cpu_smoke(modal_smoke_env: _ModalSmokeEnv, tmp_path: Path) -> None:
    """Submit a real multi-unit CPU operation to Modal and verify accepted outputs."""
    result = _run_modal_case(modal_smoke_env, tmp_path, mode="cpu")
    assert result["overall_success"] is True, result["error"]
    assert result["status"] == "succeeded", result["error"]
    assert result["disposition"] == "executed"
    metrics = result["metrics"]
    assert [row["input"] for row in metrics] == [0, 1]
    assert [row["value"] for row in metrics] == [0, 1]
    for row in metrics:
        assert row["worker_python"] != result["controller_python"]
        assert isinstance(row["worker_pid"], int)


def test_modal_gpu_smoke(modal_smoke_env: _ModalSmokeEnv, tmp_path: Path) -> None:
    """Submit a real GPU operation executing a CUDA driver kernel on Modal."""
    result = _run_modal_case(modal_smoke_env, tmp_path, mode="gpu", gpu_type="T4")
    assert result["overall_success"] is True, result["error"]
    assert result["status"] == "succeeded", result["error"]
    assert result["disposition"] == "executed"
    metrics = result["metrics"]
    assert [row["input"] for row in metrics] == [0, 1]
    assert [row["value"] for row in metrics] == [42, 42]
    for row in metrics:
        gpu_info = row["native_gpu"]
        assert gpu_info["status"] == "passed"
        assert gpu_info["input"] == 41
        assert gpu_info["output"] == 42
        assert gpu_info["device_count"] == 1
        assert isinstance(gpu_info["device"], str)
        assert gpu_info["device"]
