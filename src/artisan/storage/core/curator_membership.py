"""Accepted step exports at a curator's fixed visibility boundary."""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedOccurrence,
    AcceptedProducer,
)
from artisan.storage.core.step_history import (
    current_step_state,
    read_step_attempt,
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.retained_read import RetainedControlProof, RetainedReadSnapshot

if TYPE_CHECKING:
    from artisan.schemas.execution.curator_admission import CuratorAdmission
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.schemas.provenance.occurrence import OccurrenceAddress
    from artisan.storage.core.curator_view import CuratorView
    from artisan.storage.io.delta_files import DeltaSnapshot


ACCEPTED_STEP_VIEW = "curator/accepted_step_artifacts"
ACCEPTED_MEMBERSHIP_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "pipeline_run_id": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "step_run_id": pl.String,
    "role": pl.String,
    "artifact_type": pl.String,
    "artifact_id": pl.String,
    "origin_step_number": pl.Int32,
}
ACCEPTED_EXECUTIONS_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "step_number": pl.Int32,
    "input_role": pl.String,
    "execution_run_id": pl.String,
}
_ACCEPTED_STATUSES = {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "pipeline_run_id": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "step_run_id": pl.String,
    "role": pl.String,
    "artifact_type": pl.String,
    "artifact_id": pl.String,
}


class _FrozenMetadataRead(RetainedReadSnapshot):
    """Reuse exact terminal verification without opening newer table versions."""

    def __init__(self, view: CuratorView) -> None:
        self._view = view
        plans = {
            row["logical_commit_id"]: (
                view.committer._control_plan(row)
                if view._read is None
                else view._read.completed_control_plan(row["logical_commit_id"])
            )
            for row in view.controls.iter_rows(named=True)
        }
        super().__init__(view.committer, RetainedControlProof(view.controls, plans))

    def snapshot(self, table_path: str, *, version: int | None = None) -> DeltaSnapshot:
        captured = self._view.snapshot.table(table_path)
        if captured is None or (version is not None and version != captured.version):
            msg = "Accepted membership requires its exact captured table version"
            raise StoreIntegrityError(msg)
        return super().snapshot(table_path, version=captured.version)


def metadata_read(view: CuratorView) -> RetainedReadSnapshot:
    """Read the view's control plans once and share them between its queries."""
    if view._metadata_read is None:
        view._metadata_read = _FrozenMetadataRead(view)
    return view._metadata_read


def owning_pipeline_run(view: CuratorView, admission: CuratorAdmission) -> str:
    """Resolve immutable invocation ownership, never current result membership."""

    def read_owner(step_run_id: str) -> StepState:
        return (
            current_step_state(view.committer, step_run_id)
            if view._read is None
            else read_step_attempt(view._read, step_run_id).state
        )

    state = read_owner(admission.record.step_run_id)
    if state.step_spec_id != admission.digest:
        msg = "Curator query owner differs from its admitted invocation"
        raise StoreIntegrityError(msg)
    seen = {state.step_run_id}
    while state.replay_of_execution_run_id is not None:
        source = (
            view._visible(TablePath.EXECUTIONS.value)
            .filter(pl.col("execution_run_id") == state.replay_of_execution_run_id)
            .select("step_run_id")
            .collect()
        )
        if source.height != 1 or source.item() in seen:
            msg = "Curator replay has no unique captured source execution ancestry"
            raise StoreIntegrityError(msg)
        state = read_owner(source.item())
        seen.add(state.step_run_id)
    return state.pipeline_run_id


def current_states(view: CuratorView, pipeline_run_id: str | None) -> list[StepState]:
    """Validate complete terminal ownership before selecting current attempts."""
    if view._step_states is None:
        view._step_states = _read_step_states(view)
    return select_current_steps(view._step_states, pipeline_run_id)


def _read_step_states(view: CuratorView) -> list[StepState]:
    from artisan.storage.core.curator_evidence import curator_result_evidence

    read = metadata_read(view)
    if (
        view.snapshot.table(TablePath.STEPS.value) is None
        and "step_result" not in read.controls["commit_kind"]
    ):
        return []
    evidence_view = view._at(view.snapshot)
    _, states = read_step_history(
        read,
        curator_evidence=lambda step_run_id: curator_result_evidence(
            evidence_view, step_run_id
        ),
    )
    return states


def accepted_step_frame(
    view: CuratorView, *, pipeline_run_id: str | None = None
) -> pl.DataFrame:
    """Include ownership and empty steps in the complete cache dependency."""
    from artisan.orchestration.engine.retained_artifact_query import _step_role_exports

    run_id = view._pipeline_run_id if pipeline_run_id is None else pipeline_run_id
    states = current_states(view, run_id)
    if run_id is None and states:
        run_id = states[0].pipeline_run_id
    rows: list[
        tuple[
            str | None,
            int | None,
            str | None,
            str | None,
            str | None,
            str | None,
            str | None,
        ]
    ] = [(run_id, None, None, None, None, None, None)]
    read = metadata_read(view)
    for state in states:
        rows.append(
            (
                run_id,
                state.step_number,
                state.step_name,
                state.step_run_id,
                None,
                None,
                None,
            )
        )
        if state.status not in _ACCEPTED_STATUSES:
            continue
        rows.extend(
            (
                run_id,
                state.step_number,
                state.step_name,
                state.step_run_id,
                role,
                item.artifact_type,
                item.artifact_id,
            )
            for role, item in _step_role_exports(read, state)
        )
    return pl.DataFrame(rows, schema=_SCHEMA, orient="row").unique()


def accepted_executions(view: CuratorView) -> pl.DataFrame:
    """Name the executions behind each accepted step and each curator input."""
    from artisan.orchestration.engine.retained_artifact_query import _accepted_source

    read = metadata_read(view)
    rows: list[tuple[int | None, str | None, str]] = []
    for state in current_states(view, view._pipeline_run_id):
        if state.status not in _ACCEPTED_STATUSES:
            continue
        source = _accepted_source(read, state)
        executions = (
            _producing_executions(read, _output_occurrences(source))
            if isinstance(source, CuratorCommitPlan)
            else {item.delivery.delivery_id for item in source.selected_receipts}
        )
        rows.extend((state.step_number, None, item) for item in sorted(executions))
    if view._admission is not None:
        for role in view._admission.inputs:
            producers = [item for member in role.members for item in member.producers]
            executions = _producing_executions(read, producers)
            rows.extend((None, role.role, item) for item in sorted(executions))
    return pl.DataFrame(rows, schema=ACCEPTED_EXECUTIONS_SCHEMA, orient="row")


def _output_occurrences(plan: CuratorCommitPlan) -> list[AcceptedCuratorOccurrence]:
    return [
        AcceptedCuratorOccurrence(
            step_run_id=plan.step_run_id, plan_digest=plan.plan_digest, address=address
        )
        for group in plan.projection.outputs
        for address in group.occurrences
    ]


def _producing_executions(
    read: RetainedReadSnapshot, producers: Iterable[AcceptedProducer]
) -> set[str]:
    """Follow content that curators passed along back to its original executions."""
    executions: set[str] = set()
    sources: dict[str, dict[OccurrenceAddress, tuple[AcceptedProducer, ...]]] = {}
    pending = list(producers)
    seen: set[AcceptedCuratorOccurrence] = set()
    while pending:
        producer = pending.pop()
        if isinstance(producer, AcceptedOccurrence):
            executions.add(producer.delivery_id)
            continue
        if producer in seen:
            continue
        seen.add(producer)
        if producer.step_run_id not in sources:
            plan = read.completed_control_plan(f"step_result:{producer.step_run_id}")
            table = plan.table(TablePath.EXECUTIONS.value)
            if not isinstance(plan, CuratorCommitPlan) or table is None:
                msg = "Accepted curator content has no original execution"
                raise StoreIntegrityError(msg)
            executions.update(str(key[0]) for key in table.row_keys)
            sources[producer.step_run_id] = {
                item.occurrence.address: item.sources
                for item in plan.projection.occurrences
            }
        pending.extend(sources[producer.step_run_id][producer.address])
    return executions
