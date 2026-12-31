"""Small staged results and a separate controller process for crash/recovery tests."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

from fsspec import AbstractFileSystem

from artisan.schemas.execution.assignment import (
    AssignmentIdentity,
    DeliveryIdentity,
    StagedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.core.store_format import initialize_retained_store
from artisan.storage.io.admission import admission_directory, stage_unit_inputs
from artisan.storage.io.retained_commit import RetainedCommitter, StagedUnitCommit
from artisan.storage.io.retained_seal import load_done_marker, stage_retained_result
from fixtures.retained_results import RetainedCase, retained_case


def open_committer(
    root: str,
    fs: AbstractFileSystem,
    storage: StorageConfig,
    *,
    initialize: bool = False,
) -> RetainedCommitter:
    if initialize:
        initialize_retained_store(root, fs)
    committer = RetainedCommitter(
        root,
        f"{root}/files",
        fs=fs,
        storage_options=storage.delta_storage_options(),
    )
    if initialize:
        committer.initialize()
    return committer


def boundary_projection(case: RetainedCase) -> BoundaryProjection:
    projection = case.projection
    addresses = projection.boundary_addresses()
    return BoundaryProjection(
        boundary_inputs=projection.boundary_inputs,
        input_attribution=projection.input_attribution,
        occurrences=tuple(
            item for item in projection.occurrences if item.address in addresses
        ),
        exports=(),
        frozen_context=projection.frozen_context,
    )


def admit_case(
    committer: RetainedCommitter,
    scratch: Path,
    *,
    kind: str = "file",
    unit_index: int = 0,
    pipeline_run_id: str = "synthetic-pipeline",
    step_number: int = 7,
) -> tuple[RetainedCase, StagedDelivery]:
    case = retained_case(scratch, kind=kind)
    return case, admit_prepared_case(
        committer,
        case,
        unit_index=unit_index,
        pipeline_run_id=pipeline_run_id,
        step_number=step_number,
    )


def admit_prepared_case(
    committer: RetainedCommitter,
    case: RetainedCase,
    *,
    unit_index: int = 0,
    generation: int = 0,
    pipeline_run_id: str = "synthetic-pipeline",
    step_number: int = 7,
) -> StagedDelivery:
    attempt = case.completion().delivery.attempt.model_copy(
        update={
            "assignment": AssignmentIdentity(
                step_run_id="a" * 32, unit_index=unit_index
            ),
            "attempt": generation,
            "generation": generation,
        }
    )
    staging_root = f"{committer.delta_root}/staging"
    stage_unit_inputs(
        attempt,
        case.recipe,
        boundary_projection(case),
        case.boundary,
        pipeline_run_id=pipeline_run_id,
        step_number=step_number,
        admissions_root=f"{staging_root}/admissions",
        files_root=committer.files_root,
        fs=committer.fs,
    )
    return stage_retained_result(
        staging_root,
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=False,
        ),
        case.projection,
        case.artifacts,
        pipeline_run_id=pipeline_run_id,
        step_number=step_number,
        fs=committer.fs,
    )


def commit_receipts(
    committer: RetainedCommitter,
    receipts: Sequence[StagedDelivery],
    *,
    preserve_staging: bool = False,
) -> int:
    """Commit one or more staged deliveries through bottom-up Phases 1-5."""
    fallback_admissions = Path(f"{committer.delta_root}/staging/admissions")
    batch = []
    for receipt in receipts:
        done_path = Path(receipt.done_uri)
        # done.json sits at <staging_root>/<run>/<step>/unit_<i>/done.json
        staging_admissions = (
            done_path.parents[3] / "admissions"
            if len(done_path.parents) >= 4
            else fallback_admissions
        )
        input_dir: Path | None = None
        for root in (staging_admissions, fallback_admissions):
            candidate = Path(admission_directory(root, receipt.delivery.attempt))
            if (candidate / "admission.json").is_file():
                input_dir = candidate
                break
        batch.append(
            StagedUnitCommit(
                done_uri=receipt.done_uri,
                marker=load_done_marker(receipt.done_uri),
                input_dir=input_dir,
            )
        )
    return committer.commit_completed_batch(batch, preserve_staging=preserve_staging)


def commit_receipt(
    committer: RetainedCommitter,
    receipt: StagedDelivery,
    *,
    preserve_staging: bool = False,
) -> int:
    """Commit a single staged delivery through bottom-up Phases 1-5."""
    return commit_receipts(committer, [receipt], preserve_staging=preserve_staging)


def stop_controller(
    committer: RetainedCommitter,
    receipts: Sequence[StagedDelivery],
    storage: StorageConfig,
    stage: str,
    table_path: str | None = None,
) -> None:
    """Kill a separate controller as its batch commit reaches a chosen stage."""
    process = subprocess.run(
        [sys.executable, "-m", "fixtures.retained_acceptance"],
        input=json.dumps(
            {
                "root": committer.delta_root,
                "storage": storage.model_dump(),
                "receipts": [receipt.model_dump(mode="json") for receipt in receipts],
                "stage": stage,
                "table_path": table_path,
            }
        ),
        text=True,
        capture_output=True,
        check=False,
        timeout=45,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
    )
    assert process.returncode == 41, process.stderr


def main() -> None:
    request = json.load(sys.stdin)
    storage = StorageConfig.model_validate(request["storage"])
    committer = open_committer(request["root"], storage.filesystem(), storage)
    stop = (request["stage"], request["table_path"])

    def checkpoint(stage: str, table_path: str | None) -> None:
        reached = table_path if stop[1] is not None else None
        if (stage, reached) == stop:
            os._exit(41)

    committer._checkpoint = checkpoint
    commit_receipts(
        committer,
        [StagedDelivery.model_validate(receipt) for receipt in request["receipts"]],
    )
    msg = "Requested controller crash boundary was not reached"
    raise RuntimeError(msg)


if __name__ == "__main__":
    main()
