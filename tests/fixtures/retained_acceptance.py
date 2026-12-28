"""Small admitted results and a separate controller process for recovery tests."""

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
    SealedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
    BoundaryProjection,
    ProjectedOccurrence,
)
from artisan.storage.core.store_format import initialize_retained_store
from artisan.storage.io.admission import ProducerVerifier, publish_admission
from artisan.storage.io.assignment_journal import AssignmentJournal
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_seal import stage_retained_result
from artisan.storage.io.retained_store import initialize_framework_tables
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
    journal = AssignmentJournal(
        root, fs=fs, storage_options=storage.delta_storage_options()
    )
    if initialize:
        journal.initialize()
    committer = RetainedCommitter(
        root,
        f"{root}/files",
        journal,
        fs=fs,
        storage_options=storage.delta_storage_options(),
    )
    if initialize:
        committer.initialize()
        initialize_framework_tables(committer)
    return committer


def verify_each_producer(committer: RetainedCommitter) -> ProducerVerifier:
    """Check every producer against a store state read for that producer alone."""

    def verify(producer: AcceptedOccurrence, boundary: ProjectedOccurrence) -> None:
        committer.producer_verifier([producer])(producer, boundary)

    return verify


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
) -> tuple[RetainedCase, SealedDelivery]:
    case = retained_case(scratch, kind=kind)
    return case, admit_prepared_case(committer, case, unit_index=unit_index)


def admit_prepared_case(
    committer: RetainedCommitter,
    case: RetainedCase,
    *,
    unit_index: int = 0,
    generation: int = 0,
) -> SealedDelivery:
    attempt = case.completion().delivery.attempt.model_copy(
        update={
            "assignment": AssignmentIdentity(
                step_run_id="a" * 32, unit_index=unit_index
            ),
            "attempt": generation,
            "generation": generation,
        }
    )
    reference = publish_admission(
        attempt,
        case.recipe,
        boundary_projection(case),
        case.boundary,
        step_number=7,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        verify_producer=verify_each_producer(committer),
    )
    committer.journal.admit(attempt, admission_digest=reference.record_digest)
    return stage_retained_result(
        f"{committer.delta_root}/staging",
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=False,
        ),
        case.projection,
        case.artifacts,
        fs=committer.fs,
    )


def stop_controller(
    committer: RetainedCommitter,
    receipts: Sequence[SealedDelivery],
    storage: StorageConfig,
    boundary: str,
    table_path: str | None = None,
    *,
    unit_index: int = 0,
) -> None:
    """Kill a separate controller as one unit of its group reaches a boundary."""
    process = subprocess.run(
        [sys.executable, "-m", "fixtures.retained_acceptance"],
        input=json.dumps(
            {
                "root": committer.delta_root,
                "storage": storage.model_dump(),
                "receipts": [receipt.model_dump(mode="json") for receipt in receipts],
                "boundary": boundary,
                "table_path": table_path,
                "unit_index": unit_index,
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
    stop = (request["boundary"], request["table_path"], request["unit_index"])

    def checkpoint(
        boundary: str, receipt: SealedDelivery, table_path: str | None
    ) -> None:
        reached = table_path if boundary == "table" else None
        unit_index = receipt.delivery.attempt.assignment.unit_index
        if (boundary, reached, unit_index) == stop:
            os._exit(41)

    committer._checkpoint = checkpoint
    committer.accept_group(
        [SealedDelivery.model_validate(receipt) for receipt in request["receipts"]]
    )
    msg = "Requested controller crash boundary was not reached"
    raise RuntimeError(msg)


if __name__ == "__main__":
    main()
