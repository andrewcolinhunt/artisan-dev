"""Supported provider entry points retain typed transport and ownership seams."""

from __future__ import annotations

from inspect import Parameter, signature
from typing import get_type_hints

from artisan.orchestration import runner_api
from artisan.orchestration.runner_api import (
    ApptainerRuntime,
    ContainerLauncherIdentity,
    CuratorRunner,
    LocalRunner,
    PipelineDispatch,
    PreparedSIFEnvironment,
    WorkerExecutionContext,
    execute_inert_call,
    execute_staged_assignment,
    launch_inert_calls,
    load_staged_admission,
    serialize_worker_call,
    verify_sif_environment,
)


def test_worker_entry_points_keep_provider_signatures() -> None:
    assert list(signature(execute_staged_assignment).parameters) == [
        "admitted",
        "software",
        "context",
        "working_root",
    ]
    assert list(signature(load_staged_admission).parameters) == [
        "reference",
        "admission_dir",
        "carriers_root",
    ]
    assert {
        "PipelineDispatch",
        "WorkerExecutionContext",
        "execute_staged_assignment",
        "load_staged_admission",
    } <= set(runner_api.__all__)
    assert PipelineDispatch is not None
    assert WorkerExecutionContext is not None
    assert "application_modules" in signature(serialize_worker_call).parameters
    assert "control" in signature(execute_inert_call).parameters
    assert {"runtime_env", "preserve_working"} <= signature(
        launch_inert_calls
    ).parameters.keys()


def test_local_runner_supports_curators() -> None:
    assert isinstance(LocalRunner(), CuratorRunner)
    assert "application_modules" in signature(LocalRunner.resolve).parameters
    assert {"software", "dispatch"} <= signature(LocalRunner.launch).parameters.keys()


def test_sif_provider_contracts_keep_typed_verification_seam() -> None:
    assert {
        "ApptainerRuntime",
        "ContainerLauncherIdentity",
        "PreparedSIFEnvironment",
        "verify_sif_environment",
    } <= set(runner_api.__all__)
    assert (
        get_type_hints(ApptainerRuntime.identity)["return"] is ContainerLauncherIdentity
    )
    assert get_type_hints(verify_sif_environment) == {
        "target": PreparedSIFEnvironment,
        "apptainer": ApptainerRuntime,
        "return": type(None),
    }
    assert (
        signature(verify_sif_environment).parameters["apptainer"].kind
        is Parameter.KEYWORD_ONLY
    )
