"""Single completion-aware read boundary for Artisan Delta tables."""

from __future__ import annotations

import os
import tempfile
import threading
from collections import defaultdict
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.storage.core.table_schemas import (
    get_natural_key,
    is_global_artifact_table,
)
from artisan.storage.io.bounded_evidence import DiskTable
from artisan.storage.io.bounded_io import write_parquet_rows
from artisan.storage.io.commit_contract import LogicalEffect, TableEffect
from artisan.storage.io.delta_files import (
    DeltaSnapshot,
    StatStamp,
    _relative_path,
    _stat_regular_file,
)
from artisan.storage.io.plan_evidence import canonical_table_plan_key


def _visibility_expression(
    table_path: str, controls: pl.DataFrame, sequence: int | None = None
) -> pl.Expr:
    """Select rows of completed commits, and step rows that no commit owns.

    ``controls`` already leaves out later commits if a view ends at ``sequence``.
    """
    complete = _complete_ids(controls)
    if table_path == TablePath.CACHE_REUSE.value:
        return (pl.lit("step_result:") + pl.col("current_step_run_id")).is_in(complete)
    owner = pl.col("logical_commit_id")
    if table_path == TablePath.STEPS.value:
        lifecycle = owner.is_null() & pl.col("status").is_in(
            ["pending", "running", "failed", "cancelled", "skipped"]
        )
        if sequence is not None:
            lifecycle &= pl.col("store_sequence") <= sequence
        terminal = (
            owner == pl.lit("step_result:") + pl.col("step_run_id")
        ) & owner.is_in(complete)
        return lifecycle | terminal
    return owner.is_in(complete)


def filter_committed_rows(
    physical: pl.DataFrame,
    table_path: str,
    controls: pl.DataFrame,
) -> pl.DataFrame:
    """Apply logical visibility without a historical integrity audit."""
    return physical.filter(_visibility_expression(table_path, controls))


def audit_table_owners(
    physical: pl.DataFrame,
    table_path: str,
    controls: pl.DataFrame,
) -> None:
    """Audit physical owner/lifecycle metadata, including tables without plans."""
    if physical.is_empty():
        return
    if table_path == TablePath.CACHE_REUSE.value:
        owners = physical.select(
            (pl.lit("step_result:") + pl.col("current_step_run_id")).alias(
                "logical_commit_id"
            )
        )
        if owners["logical_commit_id"].null_count():
            msg = f"Table {table_path!r} contains unowned rows"
            raise StoreIntegrityError(msg)
        _require_known_owners(owners, controls, table_path)
        return
    if "logical_commit_id" not in physical:
        msg = f"Table {table_path!r} lacks commit ownership"
        raise StoreIntegrityError(msg)
    owned = physical.filter(pl.col("logical_commit_id").is_not_null())
    _require_known_owners(owned.select("logical_commit_id"), controls, table_path)
    if table_path == TablePath.STEPS.value:
        invalid_owner = owned.filter(
            pl.col("logical_commit_id")
            != (pl.lit("step_result:") + pl.col("step_run_id"))
        )
        invalid_lifecycle = physical.filter(
            pl.col("logical_commit_id").is_null()
            & ~pl.col("status")
            .is_in(["pending", "running", "failed", "cancelled", "skipped"])
            .fill_null(False)
        )
        if not invalid_owner.is_empty() or not invalid_lifecycle.is_empty():
            msg = "Step terminal ownership is inconsistent"
            raise StoreIntegrityError(msg)
    elif physical["logical_commit_id"].null_count():
        msg = f"Table {table_path!r} contains unowned rows"
        raise StoreIntegrityError(msg)


def verify_plan_effect(
    plan: LogicalEffect,
    table_path: str,
    physical: pl.DataFrame,
    controls: pl.DataFrame,
) -> None:
    """Prove one plan's exact effect using supplied frames, without any I/O.

    The plan's own rows may still be planned. Reusable global artifact rows
    must belong to this plan or a completed owner. Calling this for an
    undeclared table detects unexpected rows during explicit store audits.
    """
    table = plan.table(table_path)
    owned = _owned_rows(plan, table_path, physical)
    if table is None:
        if not owned.is_empty():
            msg = f"Complete commit {plan.logical_commit_id} has unplanned {table_path} rows"
            raise StoreIntegrityError(msg)
        return
    keys = list(table.natural_key)
    expected = pl.DataFrame(
        [dict(zip(keys, key, strict=True)) for key in table.row_keys],
        schema={column: physical.schema[column] for column in keys},
    )
    extras = owned.join(expected, on=keys, how="anti", nulls_equal=True)
    if not extras.is_empty():
        msg = (
            f"Complete commit {plan.logical_commit_id} owns unplanned {table_path} rows"
        )
        raise StoreIntegrityError(msg)
    if "origin_step_number" in owned:
        origins = expected.with_columns(
            pl.Series(
                "expected_origin",
                [plan.expected_origin(table_path, key) for key in table.row_keys],
                dtype=pl.Int64,
            )
        )
        joined = owned.join(origins, on=keys, how="left", nulls_equal=True)
        if joined.filter(
            ~pl.col("origin_step_number").eq_missing(pl.col("expected_origin"))
        ).height:
            msg = (
                f"Artifact origin disagrees with owning commit {plan.logical_commit_id}"
            )
            raise StoreIntegrityError(msg)
    rows = owned
    if is_global_artifact_table(table_path):
        rows = physical.filter(
            (pl.col("logical_commit_id") == plan.logical_commit_id)
            | pl.col("logical_commit_id").is_in(_complete_ids(controls))
        ).join(expected, on=keys, how="inner", nulls_equal=True)
    duplicates = rows.group_by(keys).len().filter(pl.col("len") != 1)
    if not duplicates.is_empty():
        msg = f"Duplicate natural key in table {table_path!r}"
        raise StoreIntegrityError(msg)
    if rows.height != table.row_count:
        msg = f"Complete commit {plan.logical_commit_id} is missing {table_path} rows"
        raise StoreIntegrityError(msg)
    ownerless = rows.drop("logical_commit_id") if "logical_commit_id" in rows else rows
    if (
        canonical_table_plan_key(plan.logical_commit_id, table_path, ownerless)
        != table.table_plan_key
    ):
        msg = f"Complete commit {plan.logical_commit_id} has conflicting {table_path} rows"
        raise StoreIntegrityError(msg)


def _owned_rows(
    plan: LogicalEffect, table_path: str, physical: pl.DataFrame
) -> pl.DataFrame:
    if table_path == TablePath.CACHE_REUSE.value:
        if plan.commit_kind != "step_result":
            return physical.head(0)
        return physical.filter(pl.col("current_step_run_id") == plan.step_run_id)
    return physical.filter(pl.col("logical_commit_id") == plan.logical_commit_id)


class StepTerminalRows:
    """Row locations in the full Steps frame already read by the history proof."""

    def __init__(self, rows: pl.DataFrame, plans: Collection[LogicalEffect]) -> None:
        self._rows = rows
        self._by_key: dict[tuple[Any, ...], list[int]] = defaultdict(list)
        self._by_owner: dict[str, list[int]] = defaultdict(list)
        path = TablePath.STEPS.value
        owners = {plan.logical_commit_id for plan in plans}
        expected_keys = {
            key
            for plan in plans
            if (terminal := plan.table(path)) is not None
            for key in terminal.row_keys
        }
        keys = get_natural_key(path)
        for position, (step_run_id, sequence, owner) in enumerate(
            zip(
                rows[keys[0]].to_list(),
                rows[keys[1]].to_list(),
                rows["logical_commit_id"].to_list(),
                strict=True,
            )
        ):
            key = step_run_id, sequence
            if key in expected_keys:
                self._by_key[key].append(position)
            if owner in owners:
                self._by_owner[owner].append(position)

    def effect_row(self, plan: LogicalEffect) -> dict[str, Any]:
        """Verify and return one exact completed terminal without another scan."""
        path = TablePath.STEPS.value
        table = plan.table(path)
        if table is None or table.row_count != 1:
            msg = "Complete execution/terminal effect requires one exact row"
            raise StoreIntegrityError(msg)
        wanted = set(self._by_key.get(table.row_keys[0], ()))
        owned = set(self._by_owner.get(plan.logical_commit_id, ()))
        position = None
        for index in sorted(wanted | owned):
            if index not in wanted:
                msg = f"Commit {plan.logical_commit_id} owns unplanned {path} rows"
                raise StoreIntegrityError(msg)
            owner = self._rows["logical_commit_id"][index]
            _require_key_owner(
                owner, path, owned=index in owned, global_artifacts=False
            )
            if position is not None:
                msg = f"Duplicate natural key in table {path!r}"
                raise StoreIntegrityError(msg)
            position = index
        if position is None:
            msg = f"Complete commit {plan.logical_commit_id} is missing {path} rows"
            raise StoreIntegrityError(msg)
        selected = self._rows.slice(position, 1)
        ownerless = selected.clone()
        ownerless.drop_in_place("logical_commit_id")
        if (
            canonical_table_plan_key(plan.logical_commit_id, path, ownerless)
            != table.table_plan_key
        ):
            msg = (
                f"Complete commit {plan.logical_commit_id} has conflicting {path} rows"
            )
            raise StoreIntegrityError(msg)
        return selected.row(0, named=True)


@dataclass
class EffectKeys:
    """Compact row locations for all matching values and eligible representatives.

    ``owned`` keys have a row from the scanned plan. ``supplied`` keys have a
    global artifact row from another completed commit.
    """

    matched: dict[str, set[int]] = field(default_factory=dict)
    eligible: dict[str, set[int]] = field(default_factory=dict)
    owned: set[tuple[Any, ...]] = field(default_factory=set)
    supplied: set[tuple[Any, ...]] = field(default_factory=set)

    @property
    def satisfied(self) -> set[tuple[Any, ...]]:
        """Return the keys that already have an eligible row."""
        return self.owned | self.supplied

    @property
    def superseded(self) -> set[tuple[Any, ...]]:
        """Return the plan's own keys that another completed commit also supplies."""
        return self.owned & self.supplied

    def add_eligible(
        self,
        key: tuple[Any, ...],
        path: str,
        position: int,
        *,
        owned: bool,
        table_path: str,
    ) -> None:
        """Record one eligible row, allowing one from the plan and one from others."""
        holders = self.owned if owned else self.supplied
        if key in holders:
            raise _duplicate_key(table_path)
        holders.add(key)
        self.eligible.setdefault(path, set()).add(position)


def _duplicate_key(table_path: str) -> StoreIntegrityError:
    return StoreIntegrityError(f"Duplicate natural key in table {table_path!r}")


@dataclass(frozen=True)
class _IndexedTableFile:
    rel_path: str
    stat: StatStamp
    by_owner: dict[str, tuple[tuple[int, tuple[Any, ...], int | None], ...]]
    by_key: dict[tuple[Any, ...], tuple[tuple[int, str | None], ...]]


class TableKeyIndex:
    """Stat-validated per-file natural-key/owner index for incremental proof verification."""

    def __init__(self, table_path: str) -> None:
        self.table_path = table_path
        self._lock = threading.RLock()
        self._table_id: str | None = None
        self._natural_key: tuple[str, ...] = ()
        self._owner_column: str = ""
        self._has_origin: bool = False
        self._files: dict[str, _IndexedTableFile] = {}
        self._by_owner: dict[
            str, list[tuple[str, int, tuple[Any, ...], int | None]]
        ] = defaultdict(list)
        self._by_key: dict[tuple[Any, ...], list[tuple[str, int, str | None]]] = (
            defaultdict(list)
        )

    def _reset(self) -> None:
        self._table_id = None
        self._files.clear()
        self._by_owner.clear()
        self._by_key.clear()

    def _rebuild_aggregates(self) -> None:
        self._by_owner.clear()
        self._by_key.clear()
        for entry in self._files.values():
            for owner, vals in entry.by_owner.items():
                bucket = self._by_owner[owner]
                for pos, key, origin in vals:
                    bucket.append((entry.rel_path, pos, key, origin))
            for key, kvals in entry.by_key.items():
                kbucket = self._by_key[key]
                for pos, key_owner in kvals:
                    kbucket.append((entry.rel_path, pos, key_owner))

    def _sync_unlocked(
        self,
        snapshot: DeltaSnapshot,
        natural_key: tuple[str, ...],
        owner_column: str,
    ) -> bool:
        anchors = snapshot._local_anchors
        if anchors is None:
            return False
        has_origin = "origin_step_number" in snapshot.schema
        if (
            self._table_id != snapshot.table_id
            or self._natural_key != natural_key
            or self._owner_column != owner_column
            or self._has_origin != has_origin
        ):
            self._reset()
            self._table_id = snapshot.table_id
            self._natural_key = natural_key
            self._owner_column = owner_column
            self._has_origin = has_origin

        if not snapshot.files:
            if self._files:
                self._files.clear()
                self._by_owner.clear()
                self._by_key.clear()
            return True

        snapshot_paths = {item.path for item in snapshot.files}
        dirty = [path for path in self._files if path not in snapshot_paths]
        current_stats: dict[str, StatStamp] = {}
        for item in snapshot.files:
            full = os.path.join(
                anchors.table_real, *_relative_path(item.path).split("/")
            )
            st = _stat_regular_file(full)
            if st is None:
                return False
            current_stats[item.path] = st
            existing = self._files.get(item.path)
            if existing is not None and existing.stat != st:
                dirty.append(item.path)

        if dirty:
            for path in dirty:
                self._files.pop(path, None)
            self._rebuild_aggregates()

        missing_paths = [
            item.path for item in snapshot.files if item.path not in self._files
        ]
        if missing_paths:
            columns = list(dict.fromkeys([*natural_key, owner_column]))
            if has_origin:
                columns.append("origin_step_number")
            staged_owner: dict[
                str, dict[str, list[tuple[int, tuple[Any, ...], int | None]]]
            ] = {path: defaultdict(list) for path in missing_paths}
            staged_key: dict[
                str, dict[tuple[Any, ...], list[tuple[int, str | None]]]
            ] = {path: defaultdict(list) for path in missing_paths}
            for path, positions, frame in snapshot.iter_files(
                missing_paths, columns=columns
            ):
                p_owner = staged_owner[path]
                p_key = staged_key[path]
                for position, row in zip(
                    positions, frame.iter_rows(named=True), strict=True
                ):
                    key = tuple(row[col] for col in natural_key)
                    owner = row[owner_column]
                    origin = row["origin_step_number"] if has_origin else None
                    if owner is not None:
                        p_owner[owner].append((position, key, origin))
                    p_key[key].append((position, owner))
            for path in missing_paths:
                entry = _IndexedTableFile(
                    rel_path=path,
                    stat=current_stats[path],
                    by_owner={k: tuple(v) for k, v in staged_owner[path].items()},
                    by_key={k: tuple(v) for k, v in staged_key[path].items()},
                )
                self._files[path] = entry
                for owner, vals in entry.by_owner.items():
                    bucket = self._by_owner[owner]
                    for pos, key, origin in vals:
                        bucket.append((path, pos, key, origin))
                for key, kvals in entry.by_key.items():
                    kbucket = self._by_key[key]
                    for pos, owner in kvals:
                        kbucket.append((path, pos, owner))
        return True

    def owner_positions(
        self, snapshot: DeltaSnapshot, table_path: str, owner: str
    ) -> dict[str, set[int]] | None:
        if table_path == TablePath.CACHE_REUSE.value:
            return None
        with self._lock:
            if not self._sync_unlocked(
                snapshot, get_natural_key(table_path), "logical_commit_id"
            ):
                return None
            locs: dict[str, set[int]] = {}
            for path, pos, _, _ in self._by_owner.get(owner, ()):
                locs.setdefault(path, set()).add(pos)
            return locs

    def owns_any(
        self, snapshot: DeltaSnapshot, plan: LogicalEffect, table_path: str
    ) -> bool | None:
        if (
            table_path == TablePath.CACHE_REUSE.value
            and plan.commit_kind != "step_result"
        ):
            return False
        cache = table_path == TablePath.CACHE_REUSE.value
        owner_column = "current_step_run_id" if cache else "logical_commit_id"
        plan_owner = plan.step_run_id if cache else plan.logical_commit_id
        with self._lock:
            if not self._sync_unlocked(
                snapshot, get_natural_key(table_path), owner_column
            ):
                return None
            return bool(self._by_owner.get(plan_owner))

    def scan(
        self,
        snapshot: DeltaSnapshot,
        plan: LogicalEffect,
        table: TableEffect,
        controls: pl.DataFrame,
    ) -> EffectKeys | None:
        cache = table.table_path == TablePath.CACHE_REUSE.value
        owner_column = "current_step_run_id" if cache else "logical_commit_id"
        plan_owner = plan.step_run_id if cache else plan.logical_commit_id
        wanted = set(table.row_keys)
        complete = set(_complete_ids(controls))
        global_artifacts = is_global_artifact_table(table.table_path)
        with self._lock:
            if not self._sync_unlocked(snapshot, table.natural_key, owner_column):
                return None
            for _, _, key, origin in self._by_owner.get(plan_owner, ()):
                if key not in wanted:
                    msg = f"Commit {plan.logical_commit_id} owns unplanned {table.table_path} rows"
                    raise StoreIntegrityError(msg)
                if self._has_origin and origin != plan.expected_origin(
                    table.table_path, key
                ):
                    msg = f"Artifact origin disagrees with owning commit {plan.logical_commit_id}"
                    raise StoreIntegrityError(msg)
            result = EffectKeys()
            for key in wanted:
                for path, position, owner in self._by_key.get(key, ()):
                    owned = owner == plan_owner
                    _require_key_owner(
                        owner,
                        table.table_path,
                        owned=owned,
                        global_artifacts=global_artifacts,
                    )
                    result.matched.setdefault(path, set()).add(position)
                    if owned or (global_artifacts and owner in complete):
                        result.add_eligible(
                            key,
                            path,
                            position,
                            owned=owned,
                            table_path=table.table_path,
                        )
            return result


def scan_plan_keys(
    plan: LogicalEffect,
    table: TableEffect,
    snapshot: DeltaSnapshot,
    controls: pl.DataFrame,
) -> EffectKeys:
    """Check owners and complete membership before reading matching payloads.

    ``superseded`` keys are returned only for an unfinished plan, whose next
    application deletes those rows.

    Raises:
        StoreIntegrityError: If rows have an invalid owner, an unplanned key, or
            more eligible copies than the plan's state allows.
    """
    index = getattr(snapshot, "_key_index", None)
    result = (
        index.scan(snapshot, plan, table, controls)
        if isinstance(index, TableKeyIndex)
        else None
    )
    if result is None:
        result = _scan_all_keys(plan, table, snapshot, controls)
    if result.superseded and plan.logical_commit_id in _complete_ids(controls):
        raise _duplicate_key(table.table_path)
    return result


def _scan_all_keys(
    plan: LogicalEffect,
    table: TableEffect,
    snapshot: DeltaSnapshot,
    controls: pl.DataFrame,
) -> EffectKeys:
    wanted = set(table.row_keys)
    complete = set(_complete_ids(controls))
    cache = table.table_path == TablePath.CACHE_REUSE.value
    owner_column = "current_step_run_id" if cache else "logical_commit_id"
    columns = list(dict.fromkeys([*table.natural_key, owner_column]))
    if "origin_step_number" in snapshot.schema:
        columns.append("origin_step_number")
    result = EffectKeys()
    global_artifacts = is_global_artifact_table(table.table_path)
    for path, positions, frame in snapshot.iter_located(columns):
        for position, row in zip(positions, frame.iter_rows(named=True), strict=True):
            key = tuple(row[column] for column in table.natural_key)
            owner = row[owner_column]
            owned = owner == (plan.step_run_id if cache else plan.logical_commit_id)
            if owned:
                if key not in wanted:
                    msg = f"Commit {plan.logical_commit_id} owns unplanned {table.table_path} rows"
                    raise StoreIntegrityError(msg)
                if "origin_step_number" in row and row[
                    "origin_step_number"
                ] != plan.expected_origin(table.table_path, key):
                    msg = f"Artifact origin disagrees with owning commit {plan.logical_commit_id}"
                    raise StoreIntegrityError(msg)
            if key not in wanted:
                continue
            _require_key_owner(
                owner, table.table_path, owned=owned, global_artifacts=global_artifacts
            )
            result.matched.setdefault(path, set()).add(position)
            if owned or (global_artifacts and owner in complete):
                result.add_eligible(
                    key, path, position, owned=owned, table_path=table.table_path
                )
    return result


def _require_key_owner(
    owner: str | None, table_path: str, *, owned: bool, global_artifacts: bool
) -> None:
    if owner is None:
        msg = f"Table {table_path!r} contains unowned rows"
        raise StoreIntegrityError(msg)
    if not global_artifacts and not owned:
        msg = f"Natural key already belongs to another commit in {table_path}"
        raise StoreIntegrityError(msg)


_SMALL_EFFECT_MAX_ROWS = 256
_SMALL_EFFECT_MAX_BYTES = 1_048_576


def _try_verify_small_effect(
    plan: LogicalEffect,
    table_path: str,
    table: TableEffect,
    snapshot: DeltaSnapshot,
    eligible: Mapping[str, set[int]],
    schema: dict[str, Any],
) -> bool:
    columns = list(schema)
    frames: list[pl.DataFrame] = []
    decoded_bytes = 0
    for frame in snapshot.iter_frames(columns=columns, rows_by_file=dict(eligible)):
        decoded_bytes += int(frame.estimated_size())
        if decoded_bytes > _SMALL_EFFECT_MAX_BYTES:
            return False
        frames.append(frame)
    effect_frame = pl.concat(frames) if frames else pl.DataFrame(schema=schema)
    if (
        canonical_table_plan_key(plan.logical_commit_id, table_path, effect_frame)
        != table.table_plan_key
    ):
        msg = f"Complete commit {plan.logical_commit_id} has conflicting {table_path} rows"
        raise StoreIntegrityError(msg)
    return True


def verify_snapshot_effect(
    plan: LogicalEffect,
    table_path: str,
    snapshot: DeltaSnapshot,
    controls: pl.DataFrame,
) -> None:
    """Verify a complete effect through projected keys and a bounded disk spool."""
    table = plan.table(table_path)
    if table is None:
        index = getattr(snapshot, "_key_index", None)
        if isinstance(index, TableKeyIndex):
            owns = index.owns_any(snapshot, plan, table_path)
            if owns is not None:
                if owns:
                    msg = f"Complete commit {plan.logical_commit_id} has unplanned {table_path} rows"
                    raise StoreIntegrityError(msg)
                return
        owner = (
            "current_step_run_id"
            if table_path == TablePath.CACHE_REUSE.value
            else "logical_commit_id"
        )
        for frame in snapshot.iter_frames([owner]):
            if not _owned_rows(plan, table_path, frame).is_empty():
                msg = f"Complete commit {plan.logical_commit_id} has unplanned {table_path} rows"
                raise StoreIntegrityError(msg)
        return
    selection = scan_plan_keys(plan, table, snapshot, controls)
    if selection.superseded:
        raise _duplicate_key(table_path)
    if len(selection.satisfied) != table.row_count:
        msg = f"Complete commit {plan.logical_commit_id} is missing {table_path} rows"
        raise StoreIntegrityError(msg)
    schema = {
        name: dtype
        for name, dtype in snapshot.schema.items()
        if name != "logical_commit_id"
    }
    foreign = {
        filename: positions
        for filename, matched in selection.matched.items()
        if (positions := matched - selection.eligible.get(filename, set()))
    }
    if (
        not foreign
        and table.row_count <= _SMALL_EFFECT_MAX_ROWS
        and _try_verify_small_effect(
            plan, table_path, table, snapshot, selection.eligible, schema
        )
    ):
        return
    with tempfile.TemporaryDirectory(prefix="artisan-verify-") as scratch:
        path = os.path.join(scratch, "effect.parquet")
        rows = (
            {name: row[name] for name in schema}
            for frame in snapshot.iter_frames(rows_by_file=selection.eligible)
            for row in frame.iter_rows(named=True)
        )
        write_parquet_rows(path, rows, schema)
        effect = DiskTable(table_path, [path], scratch)
        if effect.canonical_key(plan.logical_commit_id) != table.table_plan_key:
            msg = f"Complete commit {plan.logical_commit_id} has conflicting {table_path} rows"
            raise StoreIntegrityError(msg)
        for frame in snapshot.iter_frames(rows_by_file=foreign):
            for row in frame.iter_rows(named=True):
                key = tuple(row[name] for name in table.natural_key)
                if not effect.matches_row(
                    key, row, comparable=is_global_artifact_table(table_path)
                ):
                    msg = f"Natural key has conflicting values in {table_path}"
                    raise StoreIntegrityError(msg)


def _complete_ids(controls: pl.DataFrame) -> list[str]:
    if controls.is_empty():
        return []
    return [
        cid
        for cid, state in zip(
            controls["logical_commit_id"].to_list(),
            controls["state"].to_list(),
            strict=True,
        )
        if state == "complete"
    ]


def _require_known_owners(
    owners: pl.DataFrame,
    controls: pl.DataFrame,
    table_path: str,
) -> None:
    if owners.is_empty():
        return
    known = set(controls["logical_commit_id"].to_list())
    found = set(owners["logical_commit_id"].drop_nulls().to_list())
    unknown = sorted(found - known)
    if unknown:
        msg = f"Table {table_path!r} contains rows with unknown owners {unknown!r}"
        raise StoreIntegrityError(msg)
