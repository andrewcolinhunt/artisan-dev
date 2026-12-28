"""Fixed completion-aware table views for ordinary store-bound curator queries."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from inspect import signature
from typing import TYPE_CHECKING, Concatenate, cast

import polars as pl
from fsspec import AbstractFileSystem

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import AdmissionRecord
from artisan.schemas.execution.curator_admission import (
    CuratorAdmission,
    CuratorCompletedControl,
    CuratorReadSnapshot,
    CuratorTableVersion,
)
from artisan.schemas.execution.curator_cache import CuratorCacheExclusion
from artisan.schemas.execution.store_view import StoreView
from artisan.schemas.provenance.projection import AcceptedProducer
from artisan.storage.core.committed_scan import _visibility_expression
from artisan.storage.core.curator_lineage import AcceptedLineage, accepted_lineage
from artisan.storage.core.curator_membership import (
    ACCEPTED_MEMBERSHIP_SCHEMA,
    ACCEPTED_STEP_VIEW,
    accepted_step_frame,
    current_states,
    owning_pipeline_run,
)
from artisan.storage.core.curator_provenance import (
    RetainedProjections,
    artifact_edges,
    capture_retained_projections,
    execution_edges,
)
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.core.table_schemas import (
    FRAMEWORK_SCHEMAS,
    get_physical_schema_for_path,
)
from artisan.storage.io.curator_admission import read_curator_admission
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.delta_files import table_exists
from artisan.storage.io.input_registration_plan import REGISTRATION_TABLES
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_plan import retained_table_paths
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest
from artisan.utils.path import uri_join

if TYPE_CHECKING:
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.storage.cache.curator_dependencies import CuratorReadRecorder
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.core.provenance_store import ProvenanceStore


def capture_store_view(read: RetainedReadSnapshot) -> StoreView:
    """Name everything that the store shows during this read."""
    sequence = read.committer.last_sequence()
    return StoreView(
        sequence=sequence, commits_digest=_commits_digest(read.controls, sequence)
    )


def open_store_view(
    committer: RetainedCommitter,
    view: StoreView,
    *,
    _read: RetainedReadSnapshot | None = None,
) -> CuratorView:
    """Show the store as it was when the view was taken, from its current tables.

    Raises:
        StoreIntegrityError: If a commit that the view covers is missing or changed.
    """
    if _read is None:
        with committer._read_snapshot() as read:
            snapshot = open_store_view(committer, view, _read=read).snapshot
        return CuratorView(committer, snapshot, sequence=view.sequence)
    if _commits_digest(_read.controls, view.sequence) != view.commits_digest:
        msg = (
            "A commit that this step could see when it was admitted is missing from "
            "the store or has changed"
        )
        raise StoreIntegrityError(msg)
    snapshot = capture_curator_view(committer, sequence=view.sequence, _read=_read)
    return CuratorView(committer, snapshot, sequence=view.sequence, _read=_read)


def _commits_digest(controls: pl.DataFrame, sequence: int) -> str:
    covered = controls.filter(pl.col("store_sequence") <= sequence)
    rows = covered.sort("store_sequence").select(
        "store_sequence", "logical_commit_id", "plan_digest"
    )
    return compute_content_digest(canonical_json_bytes(rows.rows()))


def capture_curator_view(
    committer: RetainedCommitter,
    *,
    sequence: int | None = None,
    _read: RetainedReadSnapshot | None = None,
) -> CuratorReadSnapshot:
    """Freeze complete owners and registered versions under the controller lock.

    Only the owners up to ``sequence`` are included, if it is given.
    """
    if _read is None:
        with committer._read_snapshot() as read:
            return capture_curator_view(committer, sequence=sequence, _read=read)
    _read.require_committer(committer)
    paths = set(retained_table_paths()) | {table.value for table in FRAMEWORK_SCHEMAS}
    return capture_curator_tables(
        _read,
        (
            path
            for path in paths
            if table_exists(uri_join(committer.delta_root, path), fs=committer.fs)
        ),
        sequence=sequence,
    )


def capture_curator_tables(
    read: RetainedReadSnapshot,
    table_paths: Iterable[str],
    *,
    sequence: int | None = None,
) -> CuratorReadSnapshot:
    """Capture the required table versions and their visible owners for this read."""
    controls = read.controls.filter(pl.col("state") == "complete")
    if sequence is not None:
        controls = controls.filter(pl.col("store_sequence") <= sequence)
    return CuratorReadSnapshot(
        tables=tuple(
            CuratorTableVersion(table_path=path, version=read.snapshot(path).version)
            for path in sorted(table_paths)
        ),
        controls=tuple(
            CuratorCompletedControl.model_validate(
                {name: row[name] for name in CuratorCompletedControl.model_fields}
            )
            for row in controls.sort("logical_commit_id").iter_rows(named=True)
        ),
    )


def about_artifacts[S: ArtifactStore | ProvenanceStore, **P, R](
    method: Callable[Concatenate[S, P], R],
) -> Callable[Concatenate[S, P], R]:
    """Mark a query that depends only on the artifacts its first argument names.

    Without IDs in that argument, the query is about the whole store.
    """
    name = list(signature(method).parameters)[1]

    @wraps(method)
    def read(self: S, /, *args: P.args, **kwargs: P.kwargs) -> R:
        view = self._view
        named = args[0] if args else kwargs.get(name)
        if not isinstance(view, CuratorView) or named is None:
            return method(self, *args, **kwargs)
        ids = [named] if isinstance(named, str) else cast("Iterable[str]", named)
        with view.about(ids):
            return method(self, *args, **kwargs)

    return read


# A thread that a curator starts does not inherit this, so its queries count as wider.
_own_inputs_only: ContextVar[bool] = ContextVar("own_inputs_only", default=False)


@dataclass(frozen=True)
class SuppliedInput:
    """An input entry of a curator, with the outputs that it can stand for."""

    role: str
    artifact_id: str
    artifact_type: str
    producers: tuple[AcceptedProducer, ...]


@dataclass(frozen=True)
class ViewOwner:
    """The step attempt that a view answers for, and what the step was given."""

    step_run_id: str
    inputs: tuple[SuppliedInput, ...]
    step_spec_id: str | None = None


class CuratorView:
    """Read a fixed visible row set without hydrating unrelated artifact content."""

    def __init__(
        self,
        committer: RetainedCommitter,
        snapshot: CuratorReadSnapshot,
        *,
        sequence: int | None = None,
        _read: RetainedReadSnapshot | None = None,
    ) -> None:
        self.committer = committer
        self.sequence = sequence
        self.snapshot = CuratorReadSnapshot.model_validate(snapshot)
        if _read is not None:
            _read.require_committer(committer)
        self._read = _read
        current = committer._controls() if _read is None else _read.controls
        by_id: dict[str, list[dict[str, object]]] = {}
        for row in current.iter_rows(named=True):
            by_id.setdefault(row["logical_commit_id"], []).append(row)
        for owner in self.snapshot.controls:
            found = by_id.get(owner.logical_commit_id, ())
            if len(found) != 1:
                msg = "Frozen curator owner is no longer present"
                raise StoreIntegrityError(msg)
            row = found[0]
            if row["state"] != "complete" or any(
                row[name] != value for name, value in owner.model_dump().items()
            ):
                msg = "Frozen curator owner differs from its completed plan"
                raise StoreIntegrityError(msg)
        self.controls = current.filter(
            pl.col("logical_commit_id").is_in(
                [owner.logical_commit_id for owner in self.snapshot.controls]
            )
        )
        self._projections: RetainedProjections | None = None
        self._metadata_read: RetainedReadSnapshot | None = None
        self._step_states: list[StepState] | None = None
        self._read_recorder: CuratorReadRecorder | None = None
        self._owner: ViewOwner | None = None
        self._pipeline_run_id: str | None = None
        self.unit_inputs: frozenset[str] | None = None
        self.read_beyond_inputs = False

    @property
    def files_root(self) -> str:
        """Return the managed carrier root bound to this fixed view."""
        return self.committer.files_root

    def _at(self, snapshot: CuratorReadSnapshot) -> CuratorView:
        """Validate another exact view within the same finite read, when present."""
        return CuratorView(
            self.committer, snapshot, sequence=self.sequence, _read=self._read
        )

    def bind_admission(self, admission: CuratorAdmission) -> None:
        """Bind query defaults to immutable invocation ownership before observation."""
        owner = ViewOwner(
            admission.record.step_run_id,
            tuple(
                SuppliedInput(
                    role.role,
                    member.artifact_id,
                    member.artifact_type,
                    member.producers,
                )
                for role in admission.inputs
                for member in role.members
            ),
            step_spec_id=admission.digest,
        )
        if self.snapshot != admission.view or self._owner not in (None, owner):
            msg = "Curator query context differs from its exact admission"
            raise StoreIntegrityError(msg)
        self._owner = owner

    def bind_unit(self, record: AdmissionRecord) -> None:
        """Answer queries for the run of the step that admitted this unit."""
        boundary = record.boundary
        items = {item.address: item for item in boundary.occurrences}
        producers = {
            item.boundary: () if item.producer is None else (item.producer,)
            for item in boundary.input_attribution
        }
        self._owner = ViewOwner(
            record.attempt.assignment.step_run_id,
            tuple(
                SuppliedInput(
                    role,
                    items[address].artifact_id,
                    items[address].artifact_type,
                    producers[address],
                )
                for role, addresses in boundary.input_roles().items()
                for address in addresses
            ),
        )
        self.unit_inputs = frozenset(item.artifact_id for item in boundary.occurrences)

    def accepted_artifact_ids_by_step(
        self, artifact_type: str, *, pipeline_run_id: str | None = None
    ) -> dict[int, set[str]]:
        """Return accepted exports in the selected run, preserving repeated membership."""
        if pipeline_run_id is None:
            frame = self.scan(ACCEPTED_STEP_VIEW)
        else:
            self._observe(TablePath.STEPS.value)
            frame = accepted_step_frame(self, pipeline_run_id=pipeline_run_id).lazy()
        rows = (
            frame.filter(pl.col("artifact_type") == artifact_type)
            .select("step_number", "artifact_id")
            .collect()
        )
        selected: dict[int, set[str]] = {}
        for number, artifact_id in rows.iter_rows():
            selected.setdefault(number, set()).add(artifact_id)
        return selected

    def accepted_membership_df(
        self, *, pipeline_run_id: str | None = None
    ) -> pl.DataFrame:
        """Return run-scoped accepted membership rows with roles and origin steps."""
        if pipeline_run_id is None:
            base = (
                self.scan(ACCEPTED_STEP_VIEW)
                .filter(pl.col("artifact_id").is_not_null())
                .collect()
            )
        else:
            self._observe(TablePath.STEPS.value)
            base = accepted_step_frame(self, pipeline_run_id=pipeline_run_id).filter(
                pl.col("artifact_id").is_not_null()
            )
        if base.is_empty():
            return pl.DataFrame(schema=ACCEPTED_MEMBERSHIP_SCHEMA)
        index = (
            self.scan(TablePath.ARTIFACT_INDEX)
            .select("artifact_id", "origin_step_number")
            .collect()
        )
        return (
            base.join(index, on="artifact_id", how="left")
            .select(list(ACCEPTED_MEMBERSHIP_SCHEMA))
            .sort("step_number", "role", "artifact_id")
        )

    def accepted_lineage(self, *, before_step: int) -> AcceptedLineage:
        """Read the exact ancestry of the owning run's outputs and this curator's inputs."""
        self._observe(ACCEPTED_STEP_VIEW)
        self._bind_owning_run()
        return accepted_lineage(self, before_step=before_step)

    def _bind_owning_run(self) -> None:
        if self._owner is not None and self._pipeline_run_id is None:
            self._pipeline_run_id = owning_pipeline_run(self, self._owner)

    @contextmanager
    def about(self, artifact_ids: Iterable[str]) -> Iterator[None]:
        """Read only the content, type, name and location of these artifacts.

        That depends on nothing but the unit's inputs if it names no others. Every
        read outside this scope sets ``read_beyond_inputs``, so a new kind of query
        prevents reuse until its author puts it here.
        """
        own = (self.unit_inputs or frozenset()).issuperset(artifact_ids)
        token = _own_inputs_only.set(own)
        try:
            yield
        finally:
            _own_inputs_only.reset(token)

    def note_wider_read(self) -> None:
        """Record that the unit can depend on more of the store than its inputs."""
        if not _own_inputs_only.get():
            self.read_beyond_inputs = True

    def exclude_cache(self, reason: CuratorCacheExclusion) -> None:
        """Record an unsupported authored dependency without preventing execution."""
        self.note_wider_read()
        if self._read_recorder is not None:
            self._read_recorder.exclusions.add(reason)

    def _observe(self, table_path: str, *, direct: bool = False) -> None:
        self.note_wider_read()
        if self._read_recorder is not None:
            self._read_recorder.views.add((table_path, direct))

    def validate_binding(
        self, root: str, fs: AbstractFileSystem, storage_options: dict[str, str]
    ) -> None:
        """Reject a facade that would combine this visibility with another store."""
        if (
            root != self.committer.delta_root
            or fs is not self.committer.fs
            or storage_options != self.committer.storage_options
        ):
            msg = "Curator query view belongs to another store binding"
            raise StoreIntegrityError(msg)
        assert_retained_store(root, fs)

    def step_names(self, pipeline_run_id: str | None) -> dict[int, str]:
        """Read current names only from the captured lifecycle table version."""
        if pipeline_run_id is None and self._owner is not None:
            rows = (
                self.scan(ACCEPTED_STEP_VIEW)
                .filter(pl.col("step_number").is_not_null())
                .select("step_number", "step_name")
                .unique()
                .collect()
            )
            return dict(rows.iter_rows())
        self._observe(TablePath.STEPS.value)
        return {
            state.step_number: state.step_name
            for state in current_states(self, pipeline_run_id)
        }

    def scan(self, table: str | TablePath) -> pl.LazyFrame:
        """Scan registered rows at the captured version and completion boundary."""
        table_path = table.value if isinstance(table, TablePath) else table
        self._observe(table_path)
        if table_path == ACCEPTED_STEP_VIEW:
            self._bind_owning_run()
            return accepted_step_frame(self).lazy()
        if table_path == TablePath.LOGICAL_COMMITS.value:
            return self.controls.lazy()
        if table_path == TablePath.ARTIFACT_EDGES.value:
            return self.artifact_edges(direct=False)
        if table_path == TablePath.EXECUTION_EDGES.value:
            return pl.concat(
                [
                    self._visible(table_path),
                    execution_edges(
                        {
                            key: projection
                            for key, (_, projection) in self.projections().items()
                        }
                    ).lazy(),
                ]
            ).unique()
        return self._visible(table_path)

    def projections(self) -> RetainedProjections:
        """Capture immutable metadata once for this invocation's fixed query view."""
        if self._projections is None:
            self._projections = capture_retained_projections(self)
        return self._projections

    def artifact_edges(self, *, direct: bool) -> pl.LazyFrame:
        """Keep original direct links distinct from collapsed ancestry shortcuts."""
        self._observe(TablePath.ARTIFACT_EDGES.value, direct=direct)
        return pl.concat(
            [
                self._visible(TablePath.ARTIFACT_EDGES.value),
                artifact_edges(
                    {
                        key: projection
                        for key, (_, projection) in self.projections().items()
                    },
                    direct=direct,
                ).lazy(),
            ]
        ).unique()

    def _visible(self, table_path: str) -> pl.LazyFrame:
        physical = self.physical(table_path)
        if (
            table_path not in REGISTRATION_TABLES
            and "logical_commit_id" in physical.collect_schema()
        ):
            registrations = self.controls.filter(
                pl.col("commit_kind") == "input_registration"
            )["logical_commit_id"]
            if (
                physical.filter(
                    pl.col("logical_commit_id").is_in(registrations.implode())
                )
                .select(pl.len())
                .collect()
                .item()
            ):
                msg = "Raw registration owns an undeclared curator table effect"
                raise StoreIntegrityError(msg)
        visible = self.committed(table_path)
        if table_path in {
            TablePath.ARTIFACT_EDGES.value,
            TablePath.EXECUTION_EDGES.value,
        }:
            visible = visible.filter(
                ~pl.col("logical_commit_id").is_in(self.diagnostic_curator_owners())
            )
        return (
            visible.drop("logical_commit_id")
            if "logical_commit_id" in physical.collect_schema()
            else visible
        )

    def diagnostic_curator_owners(self) -> tuple[str, ...]:
        """Separate diagnostic graph evidence from ordinary content discovery."""
        owners = []
        for row in self.controls.filter(
            pl.col("commit_kind") == "step_result"
        ).iter_rows(named=True):
            plan = (
                self.committer._control_plan(row)
                if self._read is None
                else self._read.completed_control_plan(row["logical_commit_id"])
            )
            if isinstance(plan, CuratorCommitPlan):
                admission = read_curator_admission(
                    plan.admission,
                    delta_root=self.committer.delta_root,
                    fs=self.committer.fs,
                )
                if admission.record.replay_of_execution_run_id is not None:
                    owners.append(plan.logical_commit_id)
        return tuple(owners)

    def committed(self, table_path: str) -> pl.LazyFrame:
        """Read rows with their owners, ignoring those outside this view."""
        return self.physical(table_path).filter(
            _visibility_expression(table_path, self.controls, self.sequence)
        )

    def physical(self, table_path: str) -> pl.LazyFrame:
        """Read registered physical metadata or content at its captured version."""
        schema = get_physical_schema_for_path(table_path)
        captured = self.snapshot.table(table_path)
        if captured is None:
            return pl.DataFrame(schema=schema).lazy()
        scan = (
            pl.scan_delta(
                uri_join(self.committer.delta_root, table_path),
                version=captured.version,
                storage_options=self.committer.storage_options,
            )
            if self._read is None
            else pl.scan_delta(
                self._read.snapshot(table_path, version=captured.version).delta,
            )
        )
        if dict(scan.collect_schema()) != schema:
            msg = "Frozen curator table has an unexpected registered schema"
            raise StoreIntegrityError(msg)
        return scan
