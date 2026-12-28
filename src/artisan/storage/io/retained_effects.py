"""Prepare and recapture exact controller-owned retained-result effects."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from operator import itemgetter
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from fsspec import AbstractFileSystem
from pydantic import ValidationError

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import ManagedCarrier
from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.core.table_schemas import (
    ARTIFACT_INDEX_SCHEMA,
    ARTIFACT_LOCATIONS_SCHEMA,
)
from artisan.storage.io.admission import CapturedAdmission
from artisan.storage.io.assignment_journal import WinningDelivery
from artisan.storage.io.bounded_evidence import DiskTable
from artisan.storage.io.bounded_io import write_parquet_rows
from artisan.storage.io.publication import (
    publish_immutable_bytes,
)
from artisan.storage.io.published_effects import (
    capture_table_effects,
    publish_table_effect,
)
from artisan.storage.io.retained_plan import (
    RetainedCommitPlan,
    retained_plan_digest,
    retained_table_paths,
)
from artisan.storage.io.retained_seal import CapturedRetainedDelivery
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest
from artisan.utils.path import uri_join


@dataclass(frozen=True)
class RetainedPlanEvidence:
    """Private validated table spools with lifetime owned by the capture scope."""

    plan: RetainedCommitPlan
    tables: Mapping[str, DiskTable]


def retained_plan_directory(
    delta_root: str, assignment: AssignmentIdentity | str
) -> str:
    assignment_id = (
        assignment if isinstance(assignment, str) else assignment.assignment_id
    )
    if len(assignment_id) != 32 or any(
        char not in "0123456789abcdef" for char in assignment_id
    ):
        msg = "Retained plan has an invalid assignment identity"
        raise StoreIntegrityError(msg)
    return uri_join(delta_root, "_artisan", "retained-commits", assignment_id)


def read_retained_plan(
    delta_root: str, assignment: AssignmentIdentity | str, fs: AbstractFileSystem
) -> RetainedCommitPlan | None:
    """Read an exact canonical plan without treating its presence as acceptance."""
    path = uri_join(retained_plan_directory(delta_root, assignment), "plan.json")
    if not fs.exists(path):
        return None
    with fs.open(path, "rb", cache_type="none") as stream:
        encoded = stream.read()
    try:
        plan = RetainedCommitPlan.model_validate_json(encoded)
    except (ValidationError, json.JSONDecodeError) as exc:
        msg = "Retained plan is malformed"
        raise StoreIntegrityError(msg) from exc
    owner = plan.receipt.delivery.attempt.assignment
    identity = owner.assignment_id if isinstance(assignment, str) else owner
    if (
        identity != assignment
        or canonical_json_bytes(plan.model_dump(mode="json")) != encoded
    ):
        msg = "Retained plan has noncanonical bytes or another assignment owner"
        raise StoreIntegrityError(msg)
    return plan


def prepare_retained_plan(
    captured: CapturedRetainedDelivery,
    admission: CapturedAdmission,
    winner: WinningDelivery,
    *,
    delta_root: str,
    files_root: str,
    fs: AbstractFileSystem,
) -> RetainedCommitPlan:
    """Publish exact table evidence and its plan after caller verifies durable claim.

    Managed carrier effects remain unapplied. They are declared in this plan and
    copied only by the controller before artifact locations become visible.
    """
    if winner.receipt != captured.receipt or admission.reference.attempt != (
        captured.receipt.delivery.attempt
    ):
        msg = "Retained planning requires one matching admission and captured winner"
        raise StoreIntegrityError(msg)
    assignment = captured.receipt.delivery.attempt.assignment
    directory = retained_plan_directory(delta_root, assignment)
    logical_id = f"retained_result:{assignment.assignment_id}"
    bindings = _carrier_bindings(captured, admission)
    with TemporaryDirectory(prefix="artisan-retained-plan-") as scratch:
        sources = _table_sources(
            captured, admission, bindings, files_root, Path(scratch)
        )
        tables = tuple(
            publish_table_effect(
                logical_id, path, sources[path], directory, scratch, fs
            )
            for path in retained_table_paths()
            if path in sources
        )
    carriers = {item.digest: item for item in bindings.values()}
    payload = {
        "domain": "artisan.retained-commit",
        "receipt": captured.receipt.model_dump(mode="json"),
        "decision_sequence": winner.decision_sequence,
        "admission": admission.reference.model_dump(mode="json"),
        "step_number": admission.record.step_number,
        "tables": [table.model_dump(mode="json") for table in tables],
        "carriers": [carriers[key].model_dump(mode="json") for key in sorted(carriers)],
        "metadata": captured.manifest.metadata,
        "read_beyond_inputs": captured.manifest.completion.read_beyond_inputs,
    }
    plan = RetainedCommitPlan.model_validate(
        {**payload, "plan_digest": retained_plan_digest(payload)}
    )
    publish_immutable_bytes(
        fs,
        uri_join(directory, "plan.json"),
        canonical_json_bytes(plan.model_dump(mode="json")),
    )
    return plan


def _boundary_content(admission: CapturedAdmission) -> dict[str, Artifact]:
    """Select one artifact per trusted input ID; no staged artifact shares these IDs.

    Inputs by reference have no content here.
    """
    content: dict[str, Artifact] = {}
    artifacts = admission.artifacts or {}
    for address in sorted(artifacts, key=lambda address: address.key):
        artifact = artifacts[address]
        assert artifact.artifact_id is not None
        previous = content.setdefault(artifact.artifact_id, artifact)
        if {
            key: value
            for key, value in previous.to_row().items()
            if key != "origin_step_number"
        } != {
            key: value
            for key, value in artifact.to_row().items()
            if key != "origin_step_number"
        }:
            msg = "Retained occurrences disagree on content for one artifact identity"
            raise StoreIntegrityError(msg)
    return dict(sorted(content.items()))


def _carrier_bindings(
    captured: CapturedRetainedDelivery, admission: CapturedAdmission
) -> dict[str, ManagedCarrier]:
    bindings = dict(admission.carriers)
    carriers = {item.filename: item for item in captured.manifest.carriers}
    for binding in captured.manifest.external_bindings:
        carrier = carriers[binding.filename]
        managed = ManagedCarrier(digest=carrier.digest, size_bytes=carrier.size_bytes)
        if binding.artifact_id in bindings and bindings[binding.artifact_id] != managed:
            msg = "One retained content identity names conflicting external carriers"
            raise StoreIntegrityError(msg)
        bindings[binding.artifact_id] = managed
    return bindings


def _table_sources(
    captured: CapturedRetainedDelivery,
    admission: CapturedAdmission,
    bindings: Mapping[str, ManagedCarrier],
    files_root: str,
    scratch: Path,
) -> dict[str, str]:
    sources = {
        table.table_path: captured.tables[table.table_path].path
        for table in PROJECTION_TABLES
    }
    sections = (_boundary_content(admission), captured.content)
    kinds = {
        item.artifact_id: item.artifact_type
        for item in captured.projection.occurrences
        if any(item.artifact_id in content for content in sections)
    }
    index: list[dict[str, Any]] = []

    def rows(kind: str) -> Iterator[dict[str, Any]]:
        for content in sections:
            for artifact_id in content:
                if kinds[artifact_id] != kind:
                    continue
                row = content[artifact_id].to_row()
                index.append(
                    {
                        "artifact_id": artifact_id,
                        "artifact_type": kind,
                        "origin_step_number": row["origin_step_number"],
                        "metadata": row["metadata"],
                    }
                )
                yield row

    for kind in sorted(set(kinds.values())):
        definition = ArtifactTypeDef.get(kind)
        path = scratch / f"content-{compute_content_digest(kind.encode())}.parquet"
        write_parquet_rows(str(path), rows(kind), definition.polars_schema())
        sources[definition.table_path] = str(path)
    if index:
        path = scratch / "index.parquet"
        write_parquet_rows(
            str(path),
            sorted(index, key=itemgetter("artifact_id")),
            ARTIFACT_INDEX_SCHEMA,
        )
        sources[TablePath.ARTIFACT_INDEX.value] = str(path)
    if bindings:
        path = scratch / "locations.parquet"
        write_parquet_rows(
            str(path),
            (
                {
                    "artifact_id": artifact_id,
                    "uri": uri_join(files_root, carrier.relative_path),
                }
                for artifact_id, carrier in sorted(bindings.items())
            ),
            ARTIFACT_LOCATIONS_SCHEMA,
        )
        sources[TablePath.ARTIFACT_LOCATIONS.value] = str(path)
    return sources


@contextmanager
def capture_retained_plan(
    plan: RetainedCommitPlan, *, delta_root: str, fs: AbstractFileSystem
) -> Iterator[RetainedPlanEvidence]:
    """Recapture exact published files; no caller-built plan grants ownership."""
    assignment = plan.receipt.delivery.attempt.assignment
    if read_retained_plan(delta_root, assignment, fs) != plan:
        msg = "Persisted retained plan differs from requested effects"
        raise StoreIntegrityError(msg)
    directory = retained_plan_directory(delta_root, assignment)
    with capture_table_effects(plan, plan.tables, directory=directory, fs=fs) as tables:
        yield RetainedPlanEvidence(plan, tables)
