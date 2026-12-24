"""Verify selected calls from a separately prepared callback interpreter.

Run with the worker environment created by create_profile.py after locking it.
Pass --profile, --cache, and --output as absolute paths.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from prepared_local_application.configured_command import ConfiguredCommand

from artisan.execution import CalledOperation
from artisan.execution.environments.native import lookup_native_environment
from artisan.execution.environments.native_target import native_executable
from artisan.execution.recording.delivery_diagnostics import read_delivery_diagnostics
from artisan.operations.examples import (
    ConfiguredGenerator,
    DataGenerator,
)
from artisan.orchestration import PipelineManager, StepDisposition, StepStatus
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.retained_execution_query import (
    read_retained_execution_membership,
)
from artisan.orchestration.runners import LocalRunner
from artisan.schemas import Environment, MetricArtifact
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.storage import ArtifactStore
from artisan.storage.core.execution_source import ScientificExecutionSource
from artisan.storage.io.retained_store import open_configured_store

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--profile", type=Path, required=True)
parser.add_argument("--cache", type=Path, required=True)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
root = args.profile.resolve()
declaration = Environment.from_pixi(root / "source/pixi.toml", name="worker")
selection = {"generator": CalledOperation(DataGenerator, {"count": 3})}
runner = LocalRunner(cache_root=args.cache.resolve())
modules = ("prepared_local_application.configured_command",)
params = {"manifest": str(root / "source/pixi.toml")}
runner.prepare(
    ConfiguredCommand,
    params=params,
    called_operations=selection,
    application_modules=modules,
)
target = lookup_native_environment(declaration, cache_root=runner.cache_root)
assert target.prefix != Path(sys.prefix)
scratch = args.output.resolve()
scratch.mkdir(parents=True, exist_ok=True)
with PipelineManager.create(
    "command-handoff",
    delta_root=str(scratch / "command-delta"),
    staging_root=str(scratch / "command-staging"),
    working_root=str(scratch / "command-work"),
    default_step_runner=runner,
    application_modules=modules,
) as pipeline:
    step = pipeline.run(ConfiguredCommand, params=params, called_operations=selection)
    assert step.status == StepStatus.SUCCEEDED, step.error
    assert pipeline.ownership_state() is OwnershipState.CLOSED

    store = open_configured_store(
        pipeline.config.delta_root, files_root=pipeline.config.files_root
    )
    (role,) = read_current_step_outputs(store, step.step_run_id)
    (occurrence,) = role.occurrences
    output = ArtifactStore(pipeline.config.delta_root).get_artifact(
        occurrence.artifact.artifact_id
    )
    assert isinstance(output, MetricArtifact)
    values = dict(output.values)
    worker_pid = values.pop("worker_pid")
    command_pid = values.pop("command_pid")
    assert len({os.getpid(), worker_pid, command_pid}) == 3, output.values
    assert values == {
        "worker_python": sys.executable,
        "command_python": str(native_executable(target, "python")),
        "worker_count": 3,
        "command_counts": [3, 3],
    }, output.values

    (member,) = read_retained_execution_membership(
        store, pipeline_run_id=pipeline.config.pipeline_run_id
    )
    assert isinstance(member.source, ScientificExecutionSource)
    receipt = member.source.plan.receipt
    diagnostics = read_delivery_diagnostics(
        receipt.delivery,
        delta_root=pipeline.config.delta_root,
        fs=pipeline.config.storage.filesystem(),
        expected_seal_digest=receipt.seal_digest,
    )
    assert diagnostics is not None
    assert diagnostics.cleanup == "closed"
    (invocation,) = diagnostics.invocations
    (command,) = invocation.command_recording.commands
    assert command.environment.type == "CallbackCommandEnvironment"
    assert command.requested_argv[:3] == ["python", "-I", "-m"]
    assert output.values["command_python"] in command.argv
    assert (command.outcome, command.returncode) == ("succeeded", 0)
    print(json.dumps(output.values), flush=True)

selection = {"generator": CalledOperation(DataGenerator, {"count": 1})}
worker_runner = LocalRunner(environment=declaration, cache_root=args.cache.resolve())
worker_runner.prepare(ConfiguredGenerator, called_operations=selection)
with PipelineManager.create(
    "configured-proof",
    delta_root=str(scratch / "delta"),
    staging_root=str(scratch / "staging"),
    working_root=str(scratch / "work"),
    default_step_runner=worker_runner,
) as pipeline:
    first = pipeline.run(ConfiguredGenerator, called_operations=selection)
    assert first.status == StepStatus.SUCCEEDED, first.error
    repeated = pipeline.run(ConfiguredGenerator, called_operations=selection)
    assert repeated.disposition == StepDisposition.CACHE_HIT, repeated
    changed = pipeline.run(
        ConfiguredGenerator,
        called_operations={"generator": CalledOperation(DataGenerator, {"count": 2})},
    )
    assert changed.status == StepStatus.SUCCEEDED, changed.error
    assert changed.disposition == StepDisposition.EXECUTED, changed
    assert len(pipeline) == 3
print("Prepared parent cache reused; changed selected setting missed", flush=True)
