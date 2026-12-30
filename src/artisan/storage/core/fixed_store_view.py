"""Top-down pinned table views with shared committed_index() visibility."""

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
from artisan.schemas.execution.store_snapshot import StoreSnapshot
from artisan.schemas.execution.store_view import StoreView
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.storage.core.accepted_lineage import AcceptedLineage, accepted_lineage
from artisan.storage.core.accepted_membership import (
    ACCEPTED_MEMBERSHIP_SCHEMA,
    ACCEPTED_STEP_VIEW,
    accepted_step_frame,
    current_states,
    owning_pipeline_run,
)
from artisan.storage.core.projected_edges import (
    artifact_edges_from_view,
    execution_edges_from_view,
)
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.core.table_schemas import (
    get_physical_schema_for_path,
    is_content_table_path,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.utils.path import uri_join

if TYPE_CHECKING:
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.core.provenance_store import ProvenanceStore


def capture_store_snapshot(committer: RetainedCommitter) -> StoreSnapshot:
    """Pin Delta table versions strictly top-down (steps -> units -> provenance -> artifacts)."""
    return committer.capture_snapshot()


def capture_store_view(committer: RetainedCommitter) -> StoreView:
    """Capture a pinned top-down StoreView for a curator admission."""
    return StoreView(snapshot=committer.capture_snapshot())


def open_store_view(committer: RetainedCommitter, view: StoreView) -> FixedStoreView:
    """Open a FixedStoreView at the exact pinned table versions in ``view``."""
    return FixedStoreView(committer, view.snapshot)


def about_artifacts[S: ArtifactStore | ProvenanceStore, **P, R](
    method: Callable[Concatenate[S, P], R],
) -> Callable[Concatenate[S, P], R]:
    """Mark a query that depends only on the artifacts its first argument names.

    Without IDs in that argument, the query is about the whole store.
    """
    parameters = signature(method)
    name = list(parameters.parameters)[1]

    @wraps(method)
    def read(self: S, /, *args: P.args, **kwargs: P.kwargs) -> R:
        view = self._view
        named = args[0] if args else kwargs.get(name)
        if not isinstance(view, FixedStoreView) or named is None:
            return method(self, *args, **kwargs)
        call = parameters.bind(self, *args, **kwargs)
        if isinstance(named, Iterator):
            named = call.arguments[name] = list(named)
        ids = [named] if isinstance(named, str) else cast("Iterable[str]", named)
        with view.about(ids):
            return method(*call.args, **call.kwargs)

    return read


# A thread that a curator starts does not inherit this, so its queries count as wider.
_own_inputs_only: ContextVar[bool] = ContextVar("own_inputs_only", default=False)


@dataclass(frozen=True)
class SuppliedInput:
    """An input entry of a curator, with the outputs that it can stand for."""

    role: str
    artifact_id: str
    artifact_type: str
    producers: tuple[AcceptedOccurrence, ...]


@dataclass(frozen=True)
class ViewOwner:
    """The step attempt that a view answers for, and what the step was given."""

    step_run_id: str
    inputs: tuple[SuppliedInput, ...]


class FixedStoreView:
    """Snapshot-isolated store view pinned top-down across Delta tables.

    All unscoped ``ARTIFACT_INDEX`` reads flow through ``committed_index()``,
    semi-joining against settled ``orchestration/units`` (``completed`` and
    ``reused``) so Phase-2 rows left behind by a crash remain invisible.
    """

    def __init__(
        self,
        committer: RetainedCommitter,
        snapshot: StoreSnapshot,
    ) -> None:
        self.committer = committer
        self.snapshot = StoreSnapshot.model_validate(snapshot)
        self._step_states: list[StepState] | None = None
        self._owner: ViewOwner | None = None
        self._pipeline_run_id: str | None = None
        self.unit_inputs: frozenset[str] | None = None
        self.read_beyond_inputs = False

    @property
    def files_root(self) -> str:
        """Return the managed carrier root bound to this fixed view."""
        return self.committer.files_root

    def bind_unit(self, record: AdmissionRecord) -> None:
        """Bind a curator unit's owning step and pre-staged input IDs."""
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

    def committed_index(self) -> pl.LazyFrame:
        """Shared committed artifact index excluding uncommitted and failed-only rows.

        Semi-joins ``artifacts/index`` against ``orchestration/units``
        (``status in {"completed", "reused"}``) through ``provenance/occurrences``,
        plus ``self.unit_inputs`` for an executing curator reading its own
        pre-staged ``raw_paths`` inputs.
        """
        settled_units = (
            self.scan_raw(TablePath.UNITS)
            .filter(pl.col("status").is_in(["completed", "reused"]))
            .select("unit_id")
        )
        committed_ids = (
            self.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
            .join(settled_units, on="unit_id", how="semi")
            .select("artifact_id")
            .unique()
        )
        if self.unit_inputs:
            extra = pl.LazyFrame(
                {"artifact_id": sorted(self.unit_inputs)},
                schema={"artifact_id": pl.String},
            )
            committed_ids = pl.concat([committed_ids, extra]).unique()
        return (
            self.scan_raw(TablePath.ARTIFACT_INDEX)
            .join(committed_ids, on="artifact_id", how="semi")
            .unique(subset=["artifact_id"], keep="first")
        )

    def accepted_artifact_ids_by_step(
        self, artifact_type: str, *, pipeline_run_id: str | None = None
    ) -> dict[int, set[str]]:
        """Return accepted exports in the selected run, grouped by step number."""
        if pipeline_run_id is None:
            frame = self.scan(ACCEPTED_STEP_VIEW)
        else:
            self.note_wider_read()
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
            self.note_wider_read()
            base = accepted_step_frame(self, pipeline_run_id=pipeline_run_id).filter(
                pl.col("artifact_id").is_not_null()
            )
        if base.is_empty():
            return pl.DataFrame(schema=ACCEPTED_MEMBERSHIP_SCHEMA)
        # Base rows are already scoped to accepted settled units, so scan_raw is safe.
        index = (
            self.scan_raw(TablePath.ARTIFACT_INDEX)
            .select("artifact_id", "origin_step_number")
            .unique(subset=["artifact_id"], keep="first")
            .collect()
        )
        return (
            base.join(index, on="artifact_id", how="left")
            .select(list(ACCEPTED_MEMBERSHIP_SCHEMA))
            .sort("step_number", "role", "artifact_id")
        )

    def accepted_lineage(self, *, before_step: int) -> AcceptedLineage:
        """Read the exact ancestry of the owning run's outputs and this curator's inputs."""
        self.note_wider_read()
        self._bind_owning_run()
        return accepted_lineage(self, before_step=before_step)

    def _bind_owning_run(self) -> None:
        if self._owner is not None and self._pipeline_run_id is None:
            self._pipeline_run_id = owning_pipeline_run(self, self._owner)

    @contextmanager
    def about(self, artifact_ids: Iterable[str]) -> Iterator[None]:
        """Mark a query restricted to ``artifact_ids``; other reads disable reuse."""
        own = (self.unit_inputs or frozenset()).issuperset(artifact_ids)
        token = _own_inputs_only.set(own)
        try:
            yield
        finally:
            _own_inputs_only.reset(token)

    def note_wider_read(self) -> None:
        """Record that the unit read beyond its own inputs."""
        if not _own_inputs_only.get():
            self.read_beyond_inputs = True

    def validate_binding(
        self, root: str, fs: AbstractFileSystem, storage_options: dict[str, str]
    ) -> None:
        """Reject a facade that combines this view with a different store."""
        if (
            root != self.committer.delta_root
            or fs is not self.committer.fs
            or storage_options != self.committer.storage_options
        ):
            msg = "The query view belongs to another store binding"
            raise StoreIntegrityError(msg)
        assert_retained_store(root, fs)

    def step_names(self, pipeline_run_id: str | None) -> dict[int, str]:
        """Read current step names from the pinned steps version."""
        if pipeline_run_id is None and self._owner is not None:
            rows = (
                self.scan(ACCEPTED_STEP_VIEW)
                .filter(pl.col("step_number").is_not_null())
                .select("step_number", "step_name")
                .unique()
                .collect()
            )
            return dict(rows.iter_rows())
        self.note_wider_read()
        return {
            state.step_number: state.step_name
            for state in current_states(self, pipeline_run_id)
        }

    def scan(self, table: str | TablePath) -> pl.LazyFrame:
        """Scan visible rows at this view's pinned table versions.

        ``TablePath.ARTIFACT_INDEX`` always routes through ``committed_index()``.
        """
        table_path = table.value if isinstance(table, TablePath) else table
        self.note_wider_read()
        if table_path == ACCEPTED_STEP_VIEW:
            self._bind_owning_run()
            return accepted_step_frame(self).lazy()
        if table_path == TablePath.ARTIFACT_INDEX.value:
            return self.committed_index()
        if table_path == TablePath.ARTIFACT_LOCATIONS.value:
            return self.scan_raw(table_path).unique(
                subset=["artifact_id", "uri"], keep="first"
            )
        if is_content_table_path(table_path):
            return self.scan_raw(table_path).unique(
                subset=["artifact_id"], keep="first"
            )
        return self.scan_raw(table_path)

    def scan_raw(self, table: str | TablePath) -> pl.LazyFrame:
        """Scan the pinned Delta table version directly without visibility filtering."""
        table_path = table.value if isinstance(table, TablePath) else table
        schema = get_physical_schema_for_path(table_path)
        captured = self.snapshot.table(table_path)
        if captured is None:
            return pl.DataFrame(schema=schema).lazy()
        scan = pl.scan_delta(
            uri_join(self.committer.delta_root, table_path),
            version=captured.version,
            storage_options=self.committer.storage_options,
        )
        if dict(scan.collect_schema()) != schema:
            msg = f"Table {table_path!r} in store view has an unexpected schema"
            raise StoreIntegrityError(msg)
        return scan

    def artifact_edges(self, *, direct: bool) -> pl.LazyFrame:
        """Return content-ID edges from settled non-replay units."""
        self.note_wider_read()
        return artifact_edges_from_view(self, direct=direct)

    def execution_edges(self) -> pl.LazyFrame:
        """Return input/output content membership from settled non-replay units."""
        self.note_wider_read()
        return execution_edges_from_view(self)
