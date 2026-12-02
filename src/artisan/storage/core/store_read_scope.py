"""One fresh retained visibility boundary per ordinary store query."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from typing import Concatenate, Literal, Protocol

import polars as pl
from fsspec import AbstractFileSystem

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.storage.core.curator_view import CuratorView, capture_curator_view
from artisan.storage.core.query_view import QueryScope, QueryView
from artisan.storage.core.step_history import read_step_history, select_current_steps
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import (
    open_retained_store,
    resolve_store_files_root,
)


class RetainedStoreReadScope:
    """Share one finite proof across nested artifact and provenance queries.

    The scope holds no snapshot between calls. Concurrent callers receive their
    own view; a curator instead supplies its existing fixed view directly.
    """

    def __init__(self, committer: RetainedCommitter) -> None:
        self.committer = committer
        self._current: ContextVar[CuratorView | None] = ContextVar(
            "artisan_store_read", default=None
        )

    @property
    def files_root(self) -> str:
        """Return the managed carrier root bound to the store."""
        return self.committer.files_root

    @property
    def view(self) -> CuratorView | None:
        """Return only the calling query's view, when a query is active."""
        return self._current.get()

    def validate_binding(
        self, root: str, fs: AbstractFileSystem, storage_options: dict[str, str]
    ) -> None:
        """Reject a facade bound to another store or filesystem instance."""
        if (
            root != self.committer.delta_root
            or fs is not self.committer.fs
            or storage_options != self.committer.storage_options
        ):
            msg = "Retained query scope belongs to another store binding"
            raise StoreIntegrityError(msg)
        assert_retained_store(root, fs)

    @contextmanager
    def activate(self) -> Iterator[None]:
        """Keep nested calls on this query's proof, releasing it on every exit."""
        if self.view is not None:
            yield
            return
        with self.committer._read_snapshot() as read:
            view = _RetainedQueryView(
                self.committer,
                capture_curator_view(self.committer, _read=read),
                _read=read,
            )
            token = self._current.set(view)
            try:
                yield
            finally:
                self._current.reset(token)


class _RetainedQueryView(CuratorView):
    """Use the current query's complete lifecycle proof for ordinary names."""

    def step_names(self, pipeline_run_id: str | None) -> dict[int, str]:
        assert self._read is not None
        _, attempts = read_step_history(self._read)
        return {
            state.step_number: state.step_name
            for state in select_current_steps(attempts, pipeline_run_id)
        }


def bind_store_reads(
    root: str,
    fs: AbstractFileSystem,
    storage_options: dict[str, str],
    *,
    files_root: str | None,
    view: QueryView | None,
    scope: QueryScope | None,
    reader: Literal["artifact", "provenance"],
) -> tuple[QueryScope | None, str | None]:
    """Bind a reader to supplied visibility or create its ordinary read scope."""
    if view is not None and scope is not None:
        msg = "A store cannot combine fixed and fresh retained visibility"
        raise ValueError(msg)
    source = view if view is not None else scope
    if source is None:
        files_root = resolve_store_files_root(root, files_root, protocols=fs.protocol)
        scope = RetainedStoreReadScope(
            open_retained_store(
                root, files_root, fs=fs, storage_options=storage_options
            )
        )
        source = scope
    if (
        reader == "provenance"
        and files_root is not None
        and files_root != source.files_root
    ):
        msg = "Provenance store has another managed files root"
        raise StoreIntegrityError(msg)
    source.validate_binding(root, fs, storage_options)
    if reader == "artifact" and files_root != source.files_root:
        msg = "Artifact store has another managed files root"
        raise ArtifactIntegrityError(msg)
    return scope, source.files_root


def active_query_view(
    fixed_view: QueryView | None, scope: QueryScope | None
) -> QueryView | None:
    """Resolve the fixed or currently active view for this caller."""
    return fixed_view if scope is None else scope.view


def scan_query_view(
    view: QueryView | None, table: str | TablePath, *, direct: bool
) -> pl.LazyFrame:
    """Route table and direct provenance reads through active visibility."""
    if view is None:
        msg = "Table reads require an active query scope"
        raise RuntimeError(msg)
    if direct and table == TablePath.ARTIFACT_EDGES:
        return view.artifact_edges(direct=True)
    return view.scan(table)


class _ScopedStore(Protocol):
    _read_scope: QueryScope | None


def with_read_scope[T: _ScopedStore, **P, R](
    method: Callable[Concatenate[T, P], R],
) -> Callable[Concatenate[T, P], R]:
    """Bind ordinary retained queries while preserving fixed curator reads."""

    @wraps(method)
    def read(self: T, /, *args: P.args, **kwargs: P.kwargs) -> R:
        if self._read_scope is None:
            return method(self, *args, **kwargs)
        with self._read_scope.activate():
            return method(self, *args, **kwargs)

    return read
