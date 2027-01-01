"""Portable publication export (schema_version=2) and v1/v2 run inspection readers."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_run_status import (
    _summarize_runs,
    _terminal_unit_counts,
    started_at_by_attempt,
)
from artisan.orchestration.run_status import RunStatus, _iso, _step_status
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import ManagedArtifactBinding, ManagedCarrier
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage._publication_filesystem import _PublicationFileSystem
from artisan.storage._publication_policy import PublicationPolicy
from artisan.storage._publication_runs import (
    InspectedOwnershipResolution,
    InspectedRedaction,
)
from artisan.storage._publication_v1 import (
    V1RetainedInspectionManifest,
    read_v1_steps,
    v1_role_exports,
    v1_unit_counts,
    validate_v1_run_rows,
)
from artisan.storage._retained_publication import (
    PublicationExport,
    PublicationManifest,
    V2PublicationManifest,
    _finish_inspection,
    _inspection_digest,
    _owned_destination,
)
from artisan.storage.core.artifact_query import ArtifactRef, _parse_metadata
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.core.step_history import (
    decode_step_history,
    read_step_history,
    select_current_steps,
)
from artisan.storage.core.table_schemas import (
    ARTIFACT_INDEX_SCHEMA,
    PROVENANCE_CONTEXT_SCHEMA,
    PROVENANCE_EDGES_SCHEMA,
    PROVENANCE_OCCURRENCES_SCHEMA,
    STEPS_SCHEMA,
    UNITS_SCHEMA,
)
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    read_all_ownership_resolutions,
)
from artisan.storage.io.table_payload import capture_table_payload, stage_table_payload
from artisan.utils.hashing import compute_content_digest, compute_stream_digest


def export_retained_runs(
    reader: RetainedReader, destination: Path, *, redact: Sequence[str] = ()
) -> PublicationExport:
    """Export a quiescent store to a flat schema_version=2 PublicationExport."""
    policy = PublicationPolicy.create(redact)
    committer = reader.committer
    snapshot = committer.capture_snapshot()
    view = FixedStoreView(committer, snapshot)

    steps_rows, attempts = read_step_history(view)
    raw_resolutions = read_all_ownership_resolutions(committer.delta_root, committer.fs)
    attempts_by_id = {state.step_run_id: state for state in attempts}
    for step_id, record in raw_resolutions.items():
        target_state = attempts_by_id.get(step_id)
        if target_state is None or not is_valid_ownership_resolution(
            record, target_state
        ):
            msg = "Ownership resolution does not match a terminal unknown-cancellation attempt"
            raise StoreIntegrityError(msg)
    if any(
        state.status not in TERMINAL_STEP_STATUSES
        or state.cancellation_status == CancellationStatus.REQUESTED
        or (
            state.cancellation_status == CancellationStatus.UNKNOWN
            and not is_valid_ownership_resolution(
                raw_resolutions.get(state.step_run_id), state
            )
        )
        for state in attempts
    ):
        msg = "Run publication requires all owners and attempts quiescent"
        raise StoreIntegrityError(msg)

    redactions: list[InspectedRedaction] = []
    # Sanitize steps rows
    ordered_steps = (
        steps_rows.select(list(STEPS_SCHEMA))
        .unique()
        .sort("step_run_id", "state_sequence")
    )
    sanitized_steps = []
    for row in ordered_steps.iter_rows(named=True):
        copied = policy.row(TablePath.STEPS.value, row, {})
        for field in ("error", "input_refs_json"):
            before, after = row[field], copied[field]
            if field == "input_refs_json":
                before, after = json.loads(before), json.loads(after)
            if before != after:
                redactions.append(
                    InspectedRedaction(
                        step_run_id=row["step_run_id"],
                        location="lifecycle",
                        index=int(row["state_sequence"]),
                        field=field,
                    )
                )
        sanitized_steps.append(copied)
    steps_df = pl.DataFrame(sanitized_steps, schema=STEPS_SCHEMA)

    # Sanitize units rows
    units_raw = (
        view.scan_raw(TablePath.UNITS)
        .sort("step_run_id", "unit_index", "unit_id")
        .collect()
    )
    sanitized_units = []
    for row in units_raw.iter_rows(named=True):
        copied = dict(row)
        if copied["error"] is not None:
            new_err = policy.text(copied["error"])
            if new_err != copied["error"]:
                redactions.append(
                    InspectedRedaction(
                        step_run_id=row["step_run_id"],
                        location="unit",
                        index=int(row["unit_index"]),
                        field="error",
                    )
                )
            copied["error"] = new_err
        policy.protected(copied, TablePath.UNITS.value)
        sanitized_units.append(copied)
    units_df = pl.DataFrame(sanitized_units, schema=UNITS_SCHEMA)

    # Sanitize ownership resolutions
    ownership_resolutions: list[InspectedOwnershipResolution] = []
    for step_id in sorted(raw_resolutions):
        record = raw_resolutions[step_id]
        sanitized_reason = policy.text(record.reason)
        if sanitized_reason != record.reason:
            redactions.append(
                InspectedRedaction(
                    step_run_id=record.step_run_id,
                    location="ownership_resolution",
                    index=0,
                    field="reason",
                )
            )
        inspected_res = InspectedOwnershipResolution(
            step_run_id=record.step_run_id,
            resolved_at=record.resolved_at,
            resolution=record.resolution,
            termination_evidence=record.termination_evidence,
            reason=sanitized_reason,
            prior_status=record.prior_status,
            prior_cancellation_status=record.prior_cancellation_status,
        )
        policy.protected(
            inspected_res.model_dump(mode="json"),
            "ownership resolution assertions",
        )
        ownership_resolutions.append(inspected_res)

    settled_unit_ids = sorted(
        units_df.filter(pl.col("status").is_in(["completed", "reused"]))[
            "unit_id"
        ].to_list()
    )
    edges_df = (
        view.scan_raw(TablePath.PROVENANCE_EDGES)
        .filter(pl.col("unit_id").is_in(settled_unit_ids))
        .collect()
    )
    occ_df = (
        view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
        .filter(pl.col("unit_id").is_in(settled_unit_ids))
        .collect()
    )
    ctx_df = (
        view.scan_raw(TablePath.PROVENANCE_CONTEXT)
        .filter(pl.col("unit_id").is_in(settled_unit_ids))
        .collect()
    )
    index_df = view.committed_index().sort("artifact_id").collect()
    committed_ids = set(index_df["artifact_id"].to_list())
    locs_df = (
        view.scan_raw(TablePath.ARTIFACT_LOCATIONS)
        .filter(pl.col("artifact_id").is_in(sorted(committed_ids)))
        .unique(subset=["artifact_id"], keep="first")
        .collect()
    )
    uri_by_id = dict(locs_df.select("artifact_id", "uri").iter_rows())

    with _owned_destination(reader, destination) as target:
        carriers: dict[str, ManagedCarrier] = {}
        bindings: dict[str, ManagedArtifactBinding] = {}
        content_tables = []

        with TemporaryDirectory(prefix="artisan-pub-v2-") as scratch_str:
            scratch = Path(scratch_str)
            local_fs = LocalFileSystem()

            # Check & stage content tables by artifact type
            types_present = sorted(set(index_df["artifact_type"].to_list()))
            for kind in sorted(
                types_present, key=lambda k: ArtifactTypeDef.get(k).table_path
            ):
                defn = ArtifactTypeDef.get(kind)
                ids_for_kind = sorted(
                    index_df.filter(pl.col("artifact_type") == kind)[
                        "artifact_id"
                    ].to_list()
                )
                content_df = (
                    view.scan(defn.table_path)
                    .filter(pl.col("artifact_id").is_in(ids_for_kind))
                    .sort("artifact_id")
                    .collect()
                )
                if content_df.height != len(ids_for_kind):
                    msg = f"Content table {defn.table_path!r} is missing indexed artifacts"
                    raise StoreIntegrityError(msg)
                for row in content_df.iter_rows(named=True):
                    policy.protected(row, "artifact content and metadata")
                    if getattr(defn.model, "EXTERNALLY_BACKED", False):
                        aid = row["artifact_id"]
                        uri = uri_by_id.get(aid)
                        if not uri:
                            msg = f"Externally backed artifact {aid} has no managed location"
                            raise StoreIntegrityError(msg)
                        carrier = _copy_carrier_from_uri(committer, uri, target, policy)
                        carriers[carrier.digest] = carrier
                        bindings[aid] = ManagedArtifactBinding(
                            artifact_id=aid, carrier_digest=carrier.digest
                        )
                content_tables.append(
                    stage_table_payload(
                        defn.table_path,
                        f"content-{compute_content_digest(kind.encode())}.parquet",
                        content_df.iter_rows(named=True),
                        defn.polars_schema(),
                        str(target),
                        scratch,
                        local_fs,
                    )
                )

            # Check index metadata
            for row in index_df.iter_rows(named=True):
                policy.protected(row, "artifact index metadata")

            artifact_index = stage_table_payload(
                TablePath.ARTIFACT_INDEX.value,
                "artifact-index.parquet",
                index_df.iter_rows(named=True),
                ARTIFACT_INDEX_SCHEMA,
                str(target),
                scratch,
                local_fs,
            )
            units_file = stage_table_payload(
                TablePath.UNITS.value,
                "units.parquet",
                units_df.iter_rows(named=True),
                UNITS_SCHEMA,
                str(target),
                scratch,
                local_fs,
            )
            steps_file = stage_table_payload(
                TablePath.STEPS.value,
                "steps.parquet",
                steps_df.iter_rows(named=True),
                STEPS_SCHEMA,
                str(target),
                scratch,
                local_fs,
            )
            edges_file = stage_table_payload(
                TablePath.PROVENANCE_EDGES.value,
                "provenance-edges.parquet",
                edges_df.iter_rows(named=True),
                PROVENANCE_EDGES_SCHEMA,
                str(target),
                scratch,
                local_fs,
            )
            occ_file = stage_table_payload(
                TablePath.PROVENANCE_OCCURRENCES.value,
                "provenance-occurrences.parquet",
                occ_df.iter_rows(named=True),
                PROVENANCE_OCCURRENCES_SCHEMA,
                str(target),
                scratch,
                local_fs,
            )
            ctx_file = stage_table_payload(
                TablePath.PROVENANCE_CONTEXT.value,
                "provenance-context.parquet",
                ctx_df.iter_rows(named=True),
                PROVENANCE_CONTEXT_SCHEMA,
                str(target),
                scratch,
                local_fs,
            )

        if committer.capture_snapshot() != snapshot:
            msg = "Source store changed during publication export"
            raise StoreIntegrityError(msg)

        sorted_redactions = sorted(
            redactions,
            key=lambda item: (item.step_run_id, item.location, item.index, item.field),
        )
        payload: dict[str, object] = {
            "domain": "artisan.retained-inspection",
            "schema_version": 2,
            "purpose": "sanitized_inspection",
            "artifact_index": artifact_index.model_dump(mode="json"),
            "units": units_file.model_dump(mode="json"),
            "steps": steps_file.model_dump(mode="json"),
            "provenance_edges": edges_file.model_dump(mode="json"),
            "provenance_occurrences": occ_file.model_dump(mode="json"),
            "provenance_context": ctx_file.model_dump(mode="json"),
            "tables": [t.model_dump(mode="json") for t in content_tables],
            "carriers": [carriers[k].model_dump(mode="json") for k in sorted(carriers)],
            "external_bindings": [
                bindings[k].model_dump(mode="json") for k in sorted(bindings)
            ],
            "ownership_resolutions": [
                r.model_dump(mode="json") for r in ownership_resolutions
            ],
            "redactions": [r.model_dump(mode="json") for r in sorted_redactions],
        }
        manifest = V2PublicationManifest.model_validate(
            {**payload, "inspection_digest": _inspection_digest(payload)}
        )
        publication = _finish_inspection(target, manifest)
        _read_runs(publication)
        return publication


def _copy_carrier_from_uri(
    committer, uri: str, target: Path, policy: PublicationPolicy
) -> ManagedCarrier:
    with TemporaryDirectory(prefix="artisan-pub-carrier-") as tmp:
        staged = Path(tmp) / "carrier.bin"
        with (
            committer.fs.open(uri, "rb", cache_type="none") as src,
            staged.open("xb") as dst,
        ):
            digest, size = compute_stream_digest(src, destination=dst)
        carrier = ManagedCarrier(digest=digest, size_bytes=size)
        dest = target / carrier.relative_path
        if not dest.exists():
            dest.parent.mkdir(parents=True, exist_ok=True)
            overlap = max((len(v.encode()) for v in policy.redact), default=1) - 1
            tail = b""
            with staged.open("rb") as stream:
                while chunk := stream.read(1024 * 1024):
                    policy.protected(tail + chunk, "external artifact bytes")
                    tail = (tail + chunk)[-overlap:] if overlap else b""
            dest.write_bytes(staged.read_bytes())
        return carrier


@dataclass(frozen=True)
class _ReadRuns:
    manifest: PublicationManifest
    rows: pl.DataFrame
    attempts: list[StepState]
    index: pl.DataFrame
    units: pl.DataFrame | None = None
    occurrences: pl.DataFrame | None = None


def _read_runs(publication: PublicationExport) -> _ReadRuns:
    manifest = publication.metadata()
    if isinstance(manifest, V1RetainedInspectionManifest):
        runs = manifest.runs
        if runs is None:
            msg = "Inspection bundle has no run inventory"
            raise ValueError(msg)
        rows = read_v1_steps(publication.directory, runs.lifecycle)
        attempts = validate_v1_run_rows(manifest, rows)
        return _ReadRuns(
            manifest, rows, attempts, publication._artifact_index(manifest)
        )

    fs = _PublicationFileSystem(publication.directory)
    with TemporaryDirectory(prefix="artisan-pub-read-") as scratch_str:
        scratch = Path(scratch_str)
        steps_cap = capture_table_payload(
            manifest.steps,
            directory=str(publication.directory),
            scratch=scratch,
            expected_schema=STEPS_SCHEMA,
            fs=fs,
        )
        units_cap = capture_table_payload(
            manifest.units,
            directory=str(publication.directory),
            scratch=scratch,
            expected_schema=UNITS_SCHEMA,
            fs=fs,
        )
        occ_cap = capture_table_payload(
            manifest.provenance_occurrences,
            directory=str(publication.directory),
            scratch=scratch,
            expected_schema=PROVENANCE_OCCURRENCES_SCHEMA,
            fs=fs,
        )
        rows = pl.read_parquet(steps_cap.path)
        units = pl.read_parquet(units_cap.path)
        occurrences = pl.read_parquet(occ_cap.path)
    attempts = _validate_run_rows(manifest, rows)
    return _ReadRuns(
        manifest,
        rows,
        attempts,
        publication._artifact_index(manifest),
        units=units,
        occurrences=occurrences,
    )


def _validate_run_rows(
    manifest: PublicationManifest, rows: pl.DataFrame
) -> list[StepState]:
    """Validate and decode lifecycle rows from either a v1 or v2 manifest."""
    if isinstance(manifest, V1RetainedInspectionManifest):
        return validate_v1_run_rows(manifest, rows)
    if not rows.equals(rows.unique().sort("step_run_id", "state_sequence")):
        msg = "Inspection lifecycle must be unique and canonically ordered"
        raise StoreIntegrityError(msg)
    resolved_ids = {item.step_run_id for item in manifest.ownership_resolutions}
    attempts: list[StepState] = []
    for group in rows.partition_by("step_run_id", maintain_order=True):
        if group["state_sequence"].to_list() != list(range(group.height)):
            msg = "Inspection lifecycle has a sequence gap"
            raise StoreIntegrityError(msg)
        state = decode_step_history(group.to_dicts())
        if state.status not in TERMINAL_STEP_STATUSES or (
            state.cancellation_status == CancellationStatus.UNKNOWN
            and state.step_run_id not in resolved_ids
        ):
            msg = "Inspection lifecycle is not quiescent"
            raise StoreIntegrityError(msg)
        attempts.append(state)
    return attempts


def list_publication_runs(publication: PublicationExport) -> pl.DataFrame:
    """Read the existing history shape without live controls or artifact hydration."""
    read = _read_runs(publication)
    return _summarize_runs(read.rows, read.attempts)


def publication_run_status(
    publication: PublicationExport, pipeline_run_id: str
) -> RunStatus:
    """Read current names, counts and timing from one verified v1 or v2 bundle."""
    if not pipeline_run_id:
        msg = "Run inspection requires an explicit pipeline run"
        raise ValueError(msg)
    read = _read_runs(publication)
    states = select_current_steps(read.attempts, pipeline_run_id)
    if not states:
        return RunStatus(
            pipeline_run_id=pipeline_run_id,
            run_name=None,
            status=None,
            has_failures=False,
            step_count=0,
            started_at=None,
            ended_at=None,
            steps=[],
        )
    counts = _step_artifact_counts(read, states)
    row = (
        _summarize_runs(read.rows, read.attempts)
        .filter(pl.col("pipeline_run_id") == pipeline_run_id)
        .row(0, named=True)
    )
    if isinstance(read.manifest, V1RetainedInspectionManifest):
        assert read.manifest.runs is not None
        resolved_ids = {
            item.step_run_id for item in read.manifest.runs.ownership_resolutions
        }
    else:
        resolved_ids = {
            item.step_run_id for item in read.manifest.ownership_resolutions
        }
    started_at_map = started_at_by_attempt(read.rows)
    step_statuses = []
    for state in states:
        if isinstance(read.manifest, V1RetainedInspectionManifest):
            total_units, accepted_units, reused_units, failed_units, running_units = (
                v1_unit_counts(read.manifest, state)
            )
        else:
            total_units, accepted_units, reused_units, failed_units, running_units = (
                _terminal_unit_counts(state)
            )
        step_statuses.append(
            _step_status(
                state,
                counts.get(state.step_number, {}),
                started_at=started_at_map.get(state.step_run_id) or state.timestamp,
                ownership_resolved=(state.step_run_id in resolved_ids),
                total_units=total_units,
                accepted_units=accepted_units,
                reused_units=reused_units,
                failed_units=failed_units,
                running_units=running_units,
            )
        )
    return RunStatus(
        pipeline_run_id=pipeline_run_id,
        run_name=row["run_name"],
        status=row["status"],
        has_failures=bool(row["has_failures"]),
        step_count=int(row["step_count"]),
        started_at=_iso(row["started_at"]),
        ended_at=_iso(row["ended_at"]),
        steps=step_statuses,
    )


def query_publication_artifacts(
    publication: PublicationExport, *, pipeline_run_id: str
) -> list[ArtifactRef]:
    """Read metadata-only current-step references, deduplicated within each step."""
    if not pipeline_run_id:
        msg = "Artifact inspection requires an explicit pipeline run"
        raise ValueError(msg)
    read = _read_runs(publication)
    states = select_current_steps(read.attempts, pipeline_run_id)
    selected = _selected_step_artifacts(read, states)
    index = {row["artifact_id"]: row for row in read.index.iter_rows(named=True)}
    return [
        ArtifactRef(
            artifact_id=key,
            artifact_type=kind,
            origin_step_number=index[key]["origin_step_number"],
            current_step_number=number,
            pipeline_run_id=pipeline_run_id,
            metadata=_parse_metadata(index[key]["metadata"]),
        )
        for (number, key), kind in sorted(selected.items())
    ]


def _step_artifact_counts(
    read: _ReadRuns, states: list[StepState]
) -> dict[int, Counter[str]]:
    selected = _selected_step_artifacts(read, states)
    counts: dict[int, Counter[str]] = {}
    for (step_number, _artifact_id), kind in selected.items():
        counts.setdefault(step_number, Counter())[kind] += 1
    return counts


def _selected_step_artifacts(
    read: _ReadRuns, states: list[StepState]
) -> dict[tuple[int, str], str]:
    if isinstance(read.manifest, V1RetainedInspectionManifest):
        return {
            (state.step_number, item.artifact_id): item.artifact_type
            for state in states
            for _, item in v1_role_exports(read.manifest, state)
        }
    assert read.units is not None
    assert read.occurrences is not None
    usable = {
        state.step_run_id: state.step_number
        for state in states
        if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
    }
    if not usable:
        return {}
    settled = read.units.filter(
        pl.col("step_run_id").is_in(list(usable))
        & pl.col("status").is_in(["completed", "reused"])
    ).select("unit_id", "step_run_id")
    exports = (
        read.occurrences.filter(pl.col("kind") == "output")
        .join(settled, on="unit_id", how="inner")
        .select("step_run_id", "artifact_id", "artifact_type")
        .unique()
    )
    return {
        (usable[step_run_id], artifact_id): artifact_type
        for step_run_id, artifact_id, artifact_type in exports.iter_rows()
    }
