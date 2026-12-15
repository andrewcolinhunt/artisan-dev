"""Qualify admitted native creator calls against one local controller store.

The controller uses the normal provider runner and SDK spawn/get path. Only named
function discovery is substituted with a function in this owned ephemeral App.
This does not qualify persistent deployment or GPU execution.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import shutil
import signal
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

import modal
from final_control import ObservedRunner
from prepare_image import inventory
from progress import Progress

from artisan.modal import ModalRunner
from artisan.modal._cls_workers import AssignmentWorker
from artisan.modal.bindings import PreparedModalImage
from artisan.modal.diagnostics import redacted_message
from artisan.modal.image_store import publish_image
from artisan.modal.resolution import function_profile
from artisan.modal.submission import sensitive_values
from artisan.operations.curator.ingest_csv import IngestCSV
from artisan.operations.curator.merge import Merge
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.runner_api import (
    AssignmentDispatch,
    Environment,
    OwnershipState,
    RunnerResources,
)
from artisan.schemas.enums import CachePolicy
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.storage.io.retained_store import open_configured_store


def _expire(_signal: int, _frame: object) -> None:
    msg = "Bounded assignment workflow expired"
    raise TimeoutError(msg)


def _safe_error(error: BaseException, values: tuple[str, ...]) -> dict[str, str]:
    try:
        return {
            "type": type(error).__name__,
            "message": redacted_message(str(error), values),
        }
    except Exception:
        return {"type": "diagnostic_failure", "message": "Diagnostic formatting failed"}


def _pipeline(
    runner: ModalRunner,
    scratch: Path,
    report: dict[str, object],
    progress: Progress,
) -> None:
    storage = StorageConfig()
    values: tuple[str, ...] = ()

    def learn_dispatch(dispatch: AssignmentDispatch) -> None:
        nonlocal values
        values = tuple(dict.fromkeys((*values, *sensitive_values(dispatch))))
        progress.learn(values)

    observed = ObservedRunner(runner, on_dispatch=learn_dispatch)
    store_root = scratch / "store"
    delta_root, files_root, staging_root = (
        str(store_root / part) for part in ("delta", "files", "staging")
    )
    pipeline: PipelineManager | None = None
    body_failed = False
    try:
        report["phase"] = "store_initialization"
        progress.update(phase="store_initialization")
        pipeline = PipelineManager.create(
            name="modal-assignment-qualification",
            delta_root=delta_root,
            files_root=files_root,
            staging_root=staging_root,
            storage=storage,
            working_root=str(scratch / "working"),
            default_step_runner=observed,
            recover_staging=False,
        )
        committer = open_configured_store(
            delta_root, files_root=files_root, storage=storage
        )
        report["pipeline_run_id"] = pipeline.config.pipeline_run_id
        progress.update(pipeline_run_id=pipeline.config.pipeline_run_id)
        resources = RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:03:00")
        source = scratch / "input.csv"
        original = b"id,x,y,z,score\nsample,1,2,3,4\n"
        source.write_bytes(original)
        params = {"scale_factor": 2.0, "noise_amplitude": 0.0, "seed": 1}
        report["phase"] = "local_ingest"
        progress.update(phase="local_ingest")
        ingested = pipeline.run(
            IngestCSV, inputs=[str(source)], runner_resources=resources
        )
        assert ingested.status == StepStatus.SUCCEEDED, ingested.error
        progress.update(phase="ingest_accepted", ingest_status=ingested.status.value)
        report["ingest_status"] = ingested.status.value
        source.unlink()
        report["phase"] = "remote_transform_and_merge"
        progress.update(phase="remote_transform_and_merge")
        future = pipeline.submit(
            DataTransformer,
            inputs={"dataset": ingested.output("csv")},
            params=params,
            runner_resources=resources,
        )
        progress.update(
            phase="transform_submitted", transform_step_number=future.step_number
        )
        merge_future = pipeline.submit(
            Merge,
            inputs={
                "original": ingested.output("csv"),
                "transformed": future.output("dataset"),
            },
            runner_resources=resources,
        )
        progress.update(
            phase="merge_submitted", merge_step_number=merge_future.step_number
        )
        transformed = future.result(timeout=240)
        progress.update(
            phase="transform_result", transform_status=transformed.status.value
        )
        merged = merge_future.result(timeout=240)
        progress.update(phase="merge_result", merge_status=merged.status.value)
        assert transformed.status == merged.status == StepStatus.SUCCEEDED, (
            transformed.error,
            merged.error,
        )
        assert transformed.step_run_id
        assert merged.step_run_id
        transformed_outputs = read_current_step_outputs(
            committer, transformed.step_run_id
        )
        artifact = next(
            role.occurrences[0].artifact
            for role in transformed_outputs
            if role.role == "dataset"
        )
        row = next(csv.DictReader(io.StringIO(artifact.content.decode())))
        assert [float(row[name]) for name in ("x", "y", "z", "score")] == [
            2,
            4,
            6,
            8,
        ]
        merged_outputs = read_current_step_outputs(committer, merged.step_run_id)
        assert (
            len(
                next(
                    role.occurrences for role in merged_outputs if role.role == "merged"
                )
            )
            == 2
        )
        report["phase"] = "controller_cache_and_fresh_delivery"
        progress.update(phase="controller_cache_and_fresh_delivery")
        cached = pipeline.run(
            DataTransformer,
            inputs={"dataset": ingested.output("csv")},
            params=params,
            runner_resources=resources,
            cache_policy=CachePolicy.ALL_SUCCEEDED,
        )
        assert cached.status == StepStatus.SUCCEEDED, cached.error
        assert cached.disposition == StepDisposition.CACHE_HIT
        repeated = pipeline.run(
            DataTransformer,
            inputs={"dataset": ingested.output("csv")},
            params=params,
            runner_resources=resources,
            skip_cache=True,
        )
        assert repeated.status == StepStatus.SUCCEEDED, repeated.error
        assert repeated.disposition == StepDisposition.EXECUTED
        handles = observed.handles
        assert len(handles) == 2
        assert all(
            handle.done() and handle.ownership_state() == OwnershipState.CLOSED
            for handle in handles
        )
        receipts = [handle.result() for handle in handles]
        assert len(receipts) == 2
        assert len({receipt.delivery.delivery_id for receipt in receipts}) == 2
        report["steps"] = [
            {
                "status": result.status.value,
                "disposition": result.disposition.value,
                "step_run_id": result.step_run_id,
            }
            for result in (ingested, transformed, merged, cached, repeated)
        ]
        report["delivery_ids"] = [receipt.delivery.delivery_id for receipt in receipts]
        report["exact_outputs"] = [2, 4, 6, 8]
        report["controller_cache_skipped_sdk_entry"] = True
        report["source_removed_after_ingestion"] = not source.exists()
        assert pipeline.ownership_state() == OwnershipState.CLOSED
        report["owners_closed"] = True
    except BaseException as error:
        body_failed = True
        report["pipeline_error"] = _safe_error(error, values)
        progress.failure("pipeline_error", error)
        raise
    finally:
        cleanup_error = None
        if pipeline is not None:
            if body_failed:
                try:
                    pipeline.cancel()
                except Exception as error:
                    cleanup_error = error
                    report["pipeline_cancel_error"] = {"type": type(error).__name__}
                    progress.failure("pipeline_cancel_error", error)
            try:
                pipeline.close()
            except Exception as error:
                cleanup_error = error
                report["pipeline_cleanup_error"] = {"type": type(error).__name__}
                progress.failure("pipeline_cleanup_error", error)
            report["handle_outcomes"] = [
                {
                    "handle_type": type(handle).__name__,
                    "done": handle.done(),
                    "ownership": handle.ownership_state().value,
                    "observations": [
                        event.model_dump(mode="json")
                        for event in handle.worker_owner.observations
                    ],
                    "diagnostic_write_error": handle.worker_owner.diagnostic_write_error,
                }
                for handle in observed.handles
            ]
            progress.update(handle_outcomes=report["handle_outcomes"])
        if pipeline is None or pipeline.ownership_state() == OwnershipState.CLOSED:
            try:
                shutil.rmtree(scratch)
            except Exception as error:
                cleanup_error = error
                report["storage_cleanup_error"] = {"type": type(error).__name__}
                progress.failure("storage_cleanup_error", error)
        else:
            report["unresolved_scratch_retained"] = True
        if cleanup_error is not None and not body_failed:
            raise cleanup_error


def qualify(
    binding: PreparedModalImage,
    manifest: Path,
    cache_root: Path,
    report: dict[str, object],
    progress: Progress,
) -> None:
    os.environ["MODAL_IMAGE_BUILDER_VERSION"] = "2025.06"
    app = modal.App()
    resources = RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:03:00")
    profile = function_profile(binding.image_id, resources)
    worker_cls = app.cls(
        image=modal.Image.from_id(profile.image_id),
        cpu=profile.milli_cpu / 1000,
        memory=profile.memory_mb,
        timeout=profile.timeout_seconds,
        startup_timeout=300,
        max_containers=1,
        retries=0,
        include_source=False,
    )(AssignmentWorker)
    invoke = worker_cls().assignment
    runner = ModalRunner(
        Environment.from_pixi(manifest.resolve(), name="worker"),
        "qualification",
        cache_root=cache_root,
    )
    publish_image(binding, cache_root=cache_root)
    with app.run():
        report["app_id"] = app.app_id
        progress.update(phase="app_running", app_id=app.app_id)
        try:
            scratch = Path(tempfile.mkdtemp(prefix="modal-assignment-"))
            previous = signal.signal(signal.SIGALRM, _expire)
            signal.setitimer(signal.ITIMER_REAL, 900)
            try:
                with patch.object(ModalRunner, "_lookup_function", return_value=invoke):
                    _pipeline(runner, scratch, report, progress)
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
                signal.signal(signal.SIGALRM, previous)
        except BaseException as error:
            report["workflow_error"] = _safe_error(error, ())
            progress.failure("workflow_error", error)
            raise
    report.update(app_context_closed=True)
    progress.update(app_context_closed=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binding", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--cache-root", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    if args.report.exists():
        parser.error("Preserve earlier qualification receipts")
    binding = PreparedModalImage.model_validate_json(args.binding.read_bytes())
    before = inventory()
    report: dict[str, object] = {
        "passed": False,
        "scope": "ephemeral-sdk-native-assignment",
        "named_discovery_substituted": True,
        "persistent_deployment_qualified": False,
        "image_id": binding.image_id,
        "image_digest": binding.digest,
        "core_provider_inventory_before": before,
        "harness_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
    }
    started = time.monotonic()
    progress = Progress(args.report.with_suffix(".progress.json"))
    try:
        qualify(binding, args.manifest, args.cache_root.resolve(), report, progress)
        after = inventory()
        assert before == after
        report.update(
            passed=True, source_unchanged=True, core_provider_inventory_after=after
        )
    except Exception as error:
        report["error_type"] = type(error).__name__
        if isinstance(error, AssertionError):
            report["assertion_failed"] = True
    finally:
        progress.update(phase="finished", passed=report["passed"])
        report["diagnostic_write_error"] = progress.write_error
        progress.close()
        report["elapsed_seconds"] = time.monotonic() - started
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    sys.stdout.write(
        json.dumps({"passed": report["passed"], "report": str(args.report)}) + "\n"
    )
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
